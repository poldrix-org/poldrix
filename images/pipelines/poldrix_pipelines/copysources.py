"""Copy-step sources besides databases and URLs (Fabric: Copy's connectors): a REST API's records into a table, an SFTP
server's files into Files or a table. The run fetches; the step's writers (poldrix_pipelines: _write_batches, _upsert, _load_file)
write.

REST: GET (or POST) <base>/<path> with the connection's auth: a bearer token, basic, an API-key header or query parameter. The
records are where `records` says (data.items), or the answer itself when it's a list. Paging: page numbers, offset/limit, a
cursor taken from the answer, or the Link header's next. A next page is only ever asked of the connection's own scheme, host
and port: credentials never go anywhere else. 429 and 5xx answers are tried again (Retry-After honoured, at most 60 s).
Records are flattened into columns (a.b becomes a_b), lists and deeper objects kept as JSON text; at most MAX_RECORDS a run.

SFTP: the files matching a path or a wildcard (/outgoing/*.csv) in one folder. A host key fingerprint on the connection is
checked; without one the run logs the key it saw, to pin it.
"""
import base64
import fnmatch
import hashlib
import io
import json
import posixpath
import re
import time
import urllib.parse

MAX_RECORDS, MAX_ANSWER = 500_000, 64 * 2**20
RETRY_STATUSES = (429, 500, 502, 503, 504)


class Problem(Exception):
    """Something the person has to put right."""


# ── REST ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
def base_url(conn: dict) -> str:
    plain = '"plain": true' in (conn.get("options") or "")
    scheme, port = ("http", 80) if plain else ("https", 443)
    host = conn["host"] + ("" if int(conn.get("port") or port) == port else f":{int(conn['port'])}")
    return f"{scheme}://{host}{(conn.get('database') or '').rstrip('/')}"


def auth_of(conn: dict) -> tuple[dict, dict, tuple | None]:
    """(headers, query parameters, basic auth) the connection's auth adds to every request."""
    style, _, name = (conn.get("username") or "none").partition(":")
    secret = conn.get("password") or ""
    if style == "bearer":
        return {"Authorization": f"Bearer {secret}"}, {}, None
    if style == "basic":
        return {}, {}, (name, secret)
    if style == "header":
        return {name: secret}, {}, None
    if style == "query":
        return {}, {name: secret}, None
    return {}, {}, None


def dig(answer, path: str):
    """answer["a"]["b"] for "a.b" (None when it isn't there)."""
    v = answer
    for k in (path or "").split("."):
        if not k:
            continue
        if isinstance(v, dict):
            v = v.get(k)
        elif isinstance(v, list) and k.isdigit() and int(k) < len(v):
            v = v[int(k)]
        else:
            return None
    return v


def records_of(answer, path: str) -> list:
    v = dig(answer, path) if path else answer
    if v is None:
        return []
    if isinstance(v, list):
        return v
    if isinstance(v, dict):
        return [v]
    raise Problem(f"records: {path or 'the answer'} is a {type(v).__name__}, not a list of objects")


def same_origin(url: str, base: str) -> bool:
    """The same scheme, host and port, as requests itself will read them (urllib3's parser: urllib's reads some URLs
    differently, e.g. with a backslash). A URL with a backslash, credentials or control characters is never the same."""
    from urllib3.util import parse_url
    if re.search(r"[\\\x00-\x20\x7f]", url) or "@" in (urllib.parse.urlsplit(url).netloc or ""):
        return False
    try:
        a, b = parse_url(url), parse_url(base)
    except Exception:                                     # noqa: BLE001 — a URL it can't read: not the same
        return False
    port = lambda u: u.port or (443 if u.scheme == "https" else 80)            # noqa: E731
    return bool(a.host) and (a.scheme, (a.host or "").lower(), port(a)) == (b.scheme, (b.host or "").lower(), port(b))


def next_link(link_header: str) -> str | None:
    for part in (link_header or "").split(","):
        m = re.match(r'\s*<([^>]+)>\s*;(.*)', part)
        if m and re.search(r'rel\s*=\s*"?next"?', m.group(2)):
            return m.group(1)
    return None


def pages(get, conn: dict, path: str, opts: dict, log, method: str = "GET"):
    """The records, a page at a time. get(method, url, params, headers, auth, body) -> (status, headers, json answer)."""
    base = base_url(conn)
    headers, auth_params, basic = auth_of(conn)
    paging, size = opts.get("paging", "none"), opts.get("size")
    max_pages = opts.get("max_pages", 1000)
    split = urllib.parse.urlsplit(path)
    fixed = dict(urllib.parse.parse_qsl(split.query, keep_blank_values=True))
    url = base + split.path
    page, offset, cursor, n = opts.get("start", 1 if paging == "page" else 0), opts.get("start", 0), None, 0
    body = opts.get("body") if method == "POST" else None
    seen_cursors, seen_urls, last_digest = set(), {url}, None
    for i in range(max_pages):
        params = {**fixed, **auth_params}
        if paging == "page":
            params[opts.get("page_param") or "page"] = page
            if size:
                params[opts.get("size_param") or "per_page"] = size
        elif paging == "offset":
            params[opts.get("offset_param") or "offset"] = offset
            params[opts.get("size_param") or "limit"] = size or 100
        elif paging == "cursor" and cursor is not None:
            params[opts["cursor_param"]] = cursor
        if size and paging == "none":
            params[opts.get("size_param") or "limit"] = size
        status, head, answer = get(method, url, params if paging != "link" or i == 0 else auth_params, headers, basic, body)
        recs = records_of(answer, opts.get("records", ""))
        digest = hashlib.sha256(json.dumps(recs, sort_keys=True, default=str).encode()).hexdigest() if recs else None
        if digest and digest == last_digest and paging != "none":
            raise Problem(f"page {i + 1} is the same as the one before: the API ignores the paging "
                          f"({opts.get('page_param') or opts.get('offset_param') or opts.get('cursor_param') or 'link'}?): nothing was written")
        last_digest = digest
        n += len(recs)
        if i == 0 and size and paging in ("page", "offset") and 0 < len(recs) < size:
            log(f"the first page had {len(recs)} of the {size} asked for: the API may cap the page size (the copy goes on to an empty page)")
        yield recs
        if not recs or paging == "none" or n >= MAX_RECORDS:
            if n >= MAX_RECORDS:
                log(f"stopped at {MAX_RECORDS:,} records (a run's most): narrow it with a filter in the path, run by run")
            return
        if paging == "page":
            page += 1                                     # (until an empty page: a short one may be the API's own limit)
        elif paging == "offset":
            offset += len(recs)
        elif paging == "cursor":
            cursor = dig(answer, opts["cursor_from"])
            if cursor in (None, "", False):
                return
            key = json.dumps(cursor, default=str)
            if key in seen_cursors:
                raise Problem(f"the cursor {key[:60]} came back again: the API doesn't move on; nothing was written")
            seen_cursors.add(key)
        elif paging == "link":
            nxt = next_link(head.get("Link") or head.get("link") or "")
            if not nxt:
                return
            nxt = urllib.parse.urljoin(url, nxt)
            if not same_origin(nxt, base):            # (the next page elsewhere: never with these credentials)
                log(f"the next page is on another host ({(urllib.parse.urlsplit(nxt).hostname or '?')[:80]}): stopped there")
                return
            if nxt in seen_urls:
                raise Problem("the Link header points back to a page already read: nothing was written")
            seen_urls.add(nxt)
            url = nxt
    raise Problem(f"still more pages after {max_pages} (max_pages): raise it, or narrow the request; nothing was written")


def requester(session, log, timeout=(15, 120)):
    """get() for pages(): retries 429/5xx (Retry-After, at most 60 s), answers up to MAX_ANSWER, JSON only."""
    def get(method, url, params, headers, basic, body):
        where = urllib.parse.urlsplit(url).path                # (never the query: an API key may be in it)
        for attempt in range(1, 6):
            try:
                r = session.request(method, url, params=params, headers={"Accept": "application/json", **headers}, auth=basic,
                                    json=body, timeout=timeout, stream=True, allow_redirects=False)
            except Exception as e:                        # noqa: BLE001 — requests' message quotes the URL, query and all
                if attempt == 5:
                    raise Problem(f"{type(e).__name__} calling {where}") from None
                log(f"{type(e).__name__} calling {where}: again")
                time.sleep(2 ** attempt)
                continue
            if r.status_code in RETRY_STATUSES and attempt < 5 and (method == "GET" or r.status_code == 429):   # (a POST again only when told to wait)
                wait = r.headers.get("Retry-After", "")
                wait = min(60, int(wait)) if wait.isdigit() else 2 ** attempt
                log(f"{r.status_code}: again in {wait} s")
                r.close()
                time.sleep(wait)
                continue
            if 300 <= r.status_code < 400:
                loc = urllib.parse.urlsplit(r.headers.get("Location", ""))
                raise Problem(f"{r.status_code}: the API redirects to {loc.scheme}://{loc.netloc}{loc.path}"[:200] + "; put that address in the connection")
            if r.status_code >= 400:
                said = r.raw.read(2048, decode_content=True).decode("utf-8", "replace")
                r.close()
                raise Problem(f"{r.status_code} from {where}: {said[:300]}")
            raw = r.raw.read(MAX_ANSWER + 1, decode_content=True)
            if len(raw) > MAX_ANSWER:
                raise Problem("an answer over 64 MB: ask for smaller pages (size)")
            try:
                return r.status_code, dict(r.headers), json.loads(raw)
            except ValueError:
                raise Problem(f"the answer isn't JSON ({r.headers.get('Content-Type', '?')})") from None
        raise Problem("the API kept answering 429/5xx")
    return get


def column(name: str) -> str:
    c = re.sub(r"[^a-z0-9_]+", "_", name.lower()).strip("_") or "col"
    return ("c_" + c if c[0].isdigit() else c)[:120]


def flatten(records: list) -> tuple[list[str], list[list]]:
    """(columns, rows) of records: nested objects as a_b columns (3 levels), lists and deeper as JSON text; a column whose
    values mix kinds (numbers and text, true and 1) becomes text. Columns in first-seen order."""
    flat = []
    for r in records:
        out = {}

        def walk(v, prefix, depth):
            if isinstance(v, dict) and depth < 3 and v:
                for k, x in v.items():
                    walk(x, f"{prefix}_{k}" if prefix else str(k), depth + 1)
            elif isinstance(v, (dict, list)):
                out[prefix or "value"] = json.dumps(v, ensure_ascii=False)
            else:
                out[prefix or "value"] = v
        walk(r if isinstance(r, dict) else {"value": r}, "", 0)
        flat.append(out)
    names = list(dict.fromkeys(k for r in flat for k in r))
    kinds = {k: {("num" if isinstance(r[k], (int, float)) and not isinstance(r[k], bool) else type(r[k]).__name__)
                 for r in flat if r.get(k) is not None} for k in names}
    cols = _unique([column(k) for k in names])
    rows = []
    for r in flat:
        row = []
        for k in names:
            v = r.get(k)
            if v is not None and len(kinds[k]) > 1:
                v = json.dumps(v) if isinstance(v, bool) else str(v)
            row.append(v)
        rows.append(row)
    return cols, rows


def table_of(records: list):
    """The records as an Arrow table (flatten's columns; whole numbers mixed with fractions are fractions)."""
    import pyarrow as pa
    cols, rows = flatten(records)
    data = {c: [row[i] for row in rows] for i, c in enumerate(cols)}
    for c, vals in data.items():
        if any(isinstance(v, float) for v in vals) and any(isinstance(v, int) and not isinstance(v, bool) for v in vals):
            data[c] = [float(v) if isinstance(v, int) and not isinstance(v, bool) else v for v in vals]
    return pa.table(data)


def _unique(names: list[str]) -> list[str]:
    seen, out = {}, []
    for n in names:
        k = seen.get(n, 0)
        seen[n] = k + 1
        out.append(n if not k else f"{n}_{k + 1}")
    return out


# ── SFTP ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
def fingerprint(key) -> str:
    return "SHA256:" + base64.b64encode(hashlib.sha256(key.asbytes()).digest()).decode().rstrip("=")


def private_key(text: str):
    import paramiko
    for cls in (paramiko.Ed25519Key, paramiko.ECDSAKey, paramiko.RSAKey):
        try:
            return cls.from_private_key(io.StringIO(text))
        except Exception:                                 # noqa: BLE001 — another type
            continue
    raise Problem("the private key isn't one SFTP can use (Ed25519, ECDSA or RSA, without a passphrase)")


def sftp_open(conn: dict, log, remembered: str = "", addr: str | None = None):
    """(transport, sftp client, the host key's fingerprint). The key is checked against the connection's pinned one, or
    else the one this step saw first (`remembered`: trust on first use); a different key is refused before signing in."""
    import paramiko
    t = paramiko.Transport((addr or conn["host"], int(conn.get("port") or 22)))
    try:
        t.banner_timeout = t.handshake_timeout = t.auth_timeout = 20
        t.start_client(timeout=20)
        fp = fingerprint(t.get_remote_server_key())
        pinned = (conn.get("database") or "").rstrip("=")
        want = pinned or (remembered or "").rstrip("=")
        if want and fp != want:
            raise Problem(f"the server's host key is {fp}, not {'the connection' + chr(39) + 's' if pinned else 'the one seen on the first run,'} {want}: "
                          "refused (a different server, or its key changed: if it did, put the new key on the connection)")
        if not pinned:
            log(f"host key {fp}{' (as on the first run)' if remembered else ': remembered; put it on the connection to pin it'}")
        secret = conn.get("password") or ""
        if secret.lstrip().startswith("-----BEGIN"):
            t.auth_publickey(conn["username"], private_key(secret.replace("\r\n", "\n")))
        else:
            t.auth_password(conn["username"], secret)
        c = paramiko.SFTPClient.from_transport(t)
        c.get_channel().settimeout(120)                    # (a server that stalls: an error, not a run that hangs)
        return t, c, fp
    except Exception:
        t.close()
        raise


IN_FLIGHT = re.compile(r"^\.|\.(part|tmp|filepart|partial|crdownload)$", re.I)
MAX_FILES, SETTLE = 10_000, 60


def matching(sftp, pattern: str, now: float | None = None) -> list[tuple[str, int, int]]:
    """(path, size, mtime) of the regular files matching /folder/name-or-wildcard. A wildcard leaves out hidden files, ones
    still being uploaded (.part, .tmp …) and ones changed in the last minute (they may still be written)."""
    import stat
    folder, name = posixpath.split(pattern)
    if not any(ch in name for ch in "*?["):
        st = sftp.stat(pattern)
        return [(pattern, st.st_size, int(st.st_mtime or 0))] if stat.S_ISREG(st.st_mode) else []
    now = now or time.time()
    out = []
    for a in sftp.listdir_iter(folder or "/"):
        if len(out) >= MAX_FILES:
            raise Problem(f"over {MAX_FILES:,} files match {pattern}: narrow the wildcard")
        if (stat.S_ISREG(a.st_mode or 0) and fnmatch.fnmatchcase(a.filename, name) and not IN_FLIGHT.search(a.filename)
                and now - (a.st_mtime or 0) >= SETTLE):
            out.append((posixpath.join(folder or "/", a.filename), a.st_size or 0, int(a.st_mtime or 0)))
    return sorted(out)
