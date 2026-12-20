"""Studio's object storage, over the S3 API (decision 0002): lakehouse Files, workspace notebooks,
pipeline run outputs. SeaweedFS serves S3, so the internal model is unchanged; another S3
(an organization's own bucket) works the same way.

Keys, in the bucket `config.S3_BUCKET`:
  ws/<project>/<warehouse>/Files/...       lakehouse Files (next to its tables)
  _studio/workspaces/<project>/<name>      workspace notebooks, scripts, requirements.txt
  _studio/runs/<project>/<pipeline>/<run>/ pipeline run outputs

botocore is synchronous: calls run in a thread.
"""
import asyncio
import functools
import os
from datetime import timezone

from . import config
from .services import ApiError

ENDPOINT = config.S3_INTERNAL_ENDPOINT
PART = 8 * 1024 * 1024


@functools.lru_cache(maxsize=1)
def _client():
    import botocore.session
    from botocore.config import Config
    return botocore.session.get_session().create_client(
        "s3", endpoint_url=ENDPOINT, region_name=os.environ.get("STUDIO_S3_REGION", "us-east-1"),
        aws_access_key_id=config.STUDIO_S3_ACCESS_KEY, aws_secret_access_key=config.STUDIO_S3_SECRET_KEY,
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 4, "mode": "standard"},
                      connect_timeout=10, read_timeout=300, max_pool_connections=32))


def _bucket(bucket):
    return bucket or config.S3_BUCKET


async def _call(name, **kw):
    return await asyncio.to_thread(getattr(_client(), name), **kw)


def _missing(e) -> bool:
    from botocore.exceptions import ClientError
    return isinstance(e, ClientError) and e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404", "NotFound")


async def list_dir(prefix: str, bucket: str | None = None) -> tuple[list[str], list[dict]]:
    """(sub-folder names, files [{name, size, modified}]) directly under `prefix` (a folder: ends in /)."""
    dirs, files, token = [], [], None
    while True:
        kw = {"Bucket": _bucket(bucket), "Prefix": prefix, "Delimiter": "/", "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        r = await _call("list_objects_v2", **kw)
        dirs += [p["Prefix"][len(prefix):].rstrip("/") for p in r.get("CommonPrefixes") or []]
        files += [{"name": o["Key"][len(prefix):], "size": o["Size"],
                   "modified": o["LastModified"].astimezone(timezone.utc)}
                  for o in r.get("Contents") or [] if o["Key"] != prefix]
        if not r.get("IsTruncated"):
            return [d for d in dirs if d], files
        token = r["NextContinuationToken"]


async def walk(prefix: str, deep: bool = False, limit: int = 20_000, bucket: str | None = None) -> list[dict]:
    """Files [{name (relative), size, modified}] under `prefix`; `deep`: in its sub-folders too."""
    if not deep:
        return (await list_dir(prefix, bucket))[1][:limit]
    out, token = [], None
    while len(out) < limit:
        kw = {"Bucket": _bucket(bucket), "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        r = await _call("list_objects_v2", **kw)
        out += [{"name": o["Key"][len(prefix):], "size": o["Size"], "modified": o["LastModified"].astimezone(timezone.utc)}
                for o in r.get("Contents") or [] if o["Key"] != prefix and not o["Key"].endswith("/")]
        if not r.get("IsTruncated"):
            break
        token = r["NextContinuationToken"]
    return out[:limit]


async def each(prefix: str, delimiter: str = "", bucket: str | None = None):
    """Every file {key, size, modified} whose key starts so, page by page (delimiter "/": not in sub-folders)."""
    token = None
    while True:
        kw = {"Bucket": _bucket(bucket), "Prefix": prefix, "MaxKeys": 1000, **({"Delimiter": delimiter} if delimiter else {}), **({"ContinuationToken": token} if token else {})}
        r = await _call("list_objects_v2", **kw)
        for o in r.get("Contents") or []:
            if not o["Key"].endswith("/"):
                yield {"key": o["Key"], "size": o["Size"], "modified": o["LastModified"].astimezone(timezone.utc)}
        if not r.get("IsTruncated"):
            return
        token = r["NextContinuationToken"]


async def keys_under(prefix: str, bucket: str | None = None) -> list[str]:
    out, token = [], None
    while True:
        kw = {"Bucket": _bucket(bucket), "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        r = await _call("list_objects_v2", **kw)
        out += [o["Key"] for o in r.get("Contents") or []]
        if not r.get("IsTruncated"):
            return out
        token = r["NextContinuationToken"]


async def get(key: str, bucket: str | None = None) -> tuple[bytes, str] | None:
    """(content, last-modified ISO time), or None if there's no such object."""
    try:
        r = await _call("get_object", Bucket=_bucket(bucket), Key=key)
    except Exception as e:
        if _missing(e):
            return None
        raise
    data = await asyncio.to_thread(r["Body"].read)
    return data, r["LastModified"].astimezone(timezone.utc).isoformat()


async def get_head(key: str, n: int, bucket: str | None = None) -> tuple[bytes, int] | None:
    """The first `n` bytes of an object and its full size (None if missing): previews without
    downloading the whole file."""
    try:
        r = await _call("get_object", Bucket=_bucket(bucket), Key=key, Range=f"bytes=0-{max(0, n - 1)}")
    except Exception as e:
        if _missing(e):
            return None
        from botocore.exceptions import ClientError
        if isinstance(e, ClientError) and e.response.get("Error", {}).get("Code") == "InvalidRange":
            return b"", 0                                    # an empty file
        raise
    data = await asyncio.to_thread(r["Body"].read)
    total = int((r.get("ContentRange") or "").rpartition("/")[2] or len(data))
    return data, total


async def put(key: str, data, bucket: str | None = None):
    """Store `data`: bytes, or an async stream of byte chunks (a request body)."""
    if not isinstance(data, (bytes, bytearray)):
        return await put_stream(key, data, bucket)
    await _call("put_object", Bucket=_bucket(bucket), Key=key, Body=bytes(data))


async def put_stream(key: str, chunks, bucket: str | None = None):
    """Upload an async stream of byte chunks (multipart above one part; never all in memory)."""
    b = _bucket(bucket)
    buf, parts, upload = bytearray(), [], None
    try:
        async for c in chunks:
            buf += c
            while len(buf) >= PART:
                if upload is None:
                    upload = (await _call("create_multipart_upload", Bucket=b, Key=key))["UploadId"]
                body, buf = bytes(buf[:PART]), buf[PART:]
                r = await _call("upload_part", Bucket=b, Key=key, UploadId=upload, PartNumber=len(parts) + 1, Body=body)
                parts.append({"ETag": r["ETag"], "PartNumber": len(parts) + 1})
        if upload is None:
            await _call("put_object", Bucket=b, Key=key, Body=bytes(buf))
            return
        if buf or not parts:
            r = await _call("upload_part", Bucket=b, Key=key, UploadId=upload, PartNumber=len(parts) + 1, Body=bytes(buf))
            parts.append({"ETag": r["ETag"], "PartNumber": len(parts) + 1})
        await _call("complete_multipart_upload", Bucket=b, Key=key, UploadId=upload, MultipartUpload={"Parts": parts})
    except BaseException:
        if upload is not None:
            try:
                await _call("abort_multipart_upload", Bucket=b, Key=key, UploadId=upload)
            except Exception:
                pass
        raise


async def stream(key: str, bucket: str | None = None):
    """(async chunk iterator, close) for an object; ApiError if missing."""
    try:
        r = await _call("get_object", Bucket=_bucket(bucket), Key=key)
    except Exception as e:
        if _missing(e):
            raise ApiError("file not found")
        raise
    body = r["Body"]

    async def chunks():
        while True:
            c = await asyncio.to_thread(body.read, 1024 * 1024)
            if not c:
                return
            yield c

    async def close():
        await asyncio.to_thread(body.close)
    return chunks(), close


async def exists(key: str, bucket: str | None = None) -> bool:
    try:
        await _call("head_object", Bucket=_bucket(bucket), Key=key)
        return True
    except Exception as e:
        if _missing(e):
            return False
        raise


async def copy(src: str, dst: str, bucket: str | None = None):
    b = _bucket(bucket)
    await _call("copy_object", Bucket=b, Key=dst, CopySource={"Bucket": b, "Key": src})


async def delete(key: str, bucket: str | None = None):
    await _call("delete_object", Bucket=_bucket(bucket), Key=key)


async def delete_prefix(prefix: str, bucket: str | None = None) -> int:
    """Delete every object under `prefix` (a folder, recursively). Returns how many."""
    if not prefix or prefix in ("/", "ws/", "_studio/"):
        raise ApiError("refusing to delete a storage root")
    keys = await keys_under(prefix, bucket)
    for i in range(0, len(keys), 1000):
        await _call("delete_objects", Bucket=_bucket(bucket),
                    Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]], "Quiet": True})
    return len(keys)
