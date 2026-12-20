"""upload_file_from_url on slow or flaky sources: a broken-off download is tried again from where it stopped (HTTP Range,
or the whole file again with the written part skipped), and one that takes longer than wait_seconds goes on as a
background job (get_job follows it; a Studio restart marks it interrupted). Small, fast files answer as before."""
import asyncio
import time

import httpx
import pytest

from app import db, jobs, mcp_server as m
from app.auth import User

U = User(sid="", sub="u", username="ann", name="", token="t")
DATA = bytes(range(256)) * (3 * 4096)          # (3 MB)
MB = 1024 * 1024


class Net:
    def get_extra_info(self, k):
        return ("93.184.216.34", 443)


class Body(httpx.AsyncByteStream):
    """A response body in 64 KB pieces: it waits for `gate` before its last piece (or before `cut`), and can break off
    after `cut` bytes."""

    def __init__(self, data, cut=None, gate=None):
        self.data, self.cut, self.gate = data, cut, gate

    async def __aiter__(self):
        for i in range(0, len(self.data), 65536):
            if self.gate is not None and i + 65536 >= min(len(self.data), self.cut or len(self.data)):
                await self.gate.wait()
            if self.cut is not None and i >= self.cut:
                raise httpx.ReadError("connection reset")
            yield self.data[i:i + 65536]


@pytest.fixture
def web(monkeypatch):
    """A fake internet: `serve(request, n)` answers the n-th request (0-based); what was asked and written is kept."""
    jobs.init()
    db.x("delete from jobs")
    seen = {"requests": [], "resolved": [], "written": {}}

    async def lh(name, write=False):
        return "p"

    async def at(pid, lakehouse, path, write=False):
        return pid, lakehouse, path

    async def resolve(url, gateway_ok=False):
        seen["resolved"].append(url)
        return httpx.URL("https://93.184.216.34" + httpx.URL(url).raw_path.decode()), {"Host": httpx.URL(url).host}, {}

    async def write(pid, lakehouse, path, data):
        seen["written"][path] = b"".join([x async for x in data])

    real_client, real_sleep = httpx.AsyncClient, asyncio.sleep

    async def fast(s):
        await real_sleep(0)

    def handler(request):
        seen["requests"].append(request)
        r = seen["serve"](request, len(seen["requests"]) - 1)
        r.extensions["network_stream"] = Net()
        return r
    monkeypatch.setattr(m, "_lh", lh)
    monkeypatch.setattr(m, "_files_at", at)
    monkeypatch.setattr(m, "_resolve_public", resolve)
    monkeypatch.setattr(m.lakefiles, "write", write)
    monkeypatch.setattr(m.httpx, "AsyncClient", lambda **k: real_client(transport=httpx.MockTransport(handler)))
    monkeypatch.setattr(m.asyncio, "sleep", fast)
    return seen


def whole(etag='"v1"', ranges=True, cut=None, gate=None, data=DATA):
    h = {"content-length": str(len(data)), "etag": etag, **({"accept-ranges": "bytes"} if ranges else {})}
    return httpx.Response(200, headers=h, stream=Body(data, cut, gate))


def rest(request, etag='"v1"'):
    start = int(request.headers["range"].removeprefix("bytes=").rstrip("-"))
    return httpx.Response(206, headers={"content-range": f"bytes {start}-{len(DATA) - 1}/{len(DATA)}", "etag": etag,
                                        "content-length": str(len(DATA) - start)}, stream=Body(DATA[start:]))


def test_a_broken_download_resumes_where_it_stopped(web):
    web["serve"] = lambda req, n: whole(cut=MB + MB // 2) if n == 0 else rest(req)
    got = asyncio.run(m.upload_file_from_url("lh", "https://archive.example/data/x.csv.gz"))
    assert got == {"written": "Files/x.csv.gz", "size": len(DATA)} and web["written"]["x.csv.gz"] == DATA
    first, second = web["requests"]
    assert "range" not in first.headers and first.headers["accept-encoding"] == "identity"
    assert second.headers["range"] == f"bytes={MB + MB // 2}-" and second.headers["if-range"] == '"v1"'   # (all that was passed on: 1.5 MB)
    assert web["resolved"].count("https://archive.example/data/x.csv.gz") >= 2               # (every try checks the address again)


def test_a_server_without_ranges_sends_it_all_again_and_the_written_part_is_skipped(web):
    web["serve"] = lambda req, n: whole(ranges=False, cut=2 * MB + 10) if n == 0 else whole(ranges=False)
    got = asyncio.run(m.upload_file_from_url("lh", "https://plain.example/y.bin", "raw/y.bin"))
    assert got["size"] == len(DATA) and web["written"]["raw/y.bin"] == DATA
    assert "range" not in web["requests"][1].headers


def test_a_file_that_changed_meanwhile_is_not_glued_together(web):
    v2 = DATA[::-1]
    web["serve"] = lambda req, n: whole(cut=MB + 5) if n == 0 else whole(etag='"v2"', data=v2)
    got = asyncio.run(m.upload_file_from_url("lh", "https://moving.example/z.csv"))
    assert web["written"]["z.csv"] == v2 and got["size"] == len(v2)      # (v2 from byte 0: never v1's start and v2's end)
    assert "range" not in web["requests"][-1].headers


def test_without_a_validator_a_broken_download_starts_again_from_zero(web):
    def serve(req, n):
        r = whole(ranges=True, cut=MB + 5 if n == 0 else None)
        del r.headers["etag"]
        return r
    web["serve"] = serve
    got = asyncio.run(m.upload_file_from_url("lh", "https://noetag.example/n.bin"))
    assert web["written"]["n.bin"] == DATA and got["size"] == len(DATA)
    assert all("range" not in r.headers for r in web["requests"])           # (no Range, no skipped prefix: nothing to tell versions by)


def test_a_file_that_keeps_changing_is_given_up_on(web):
    web["serve"] = lambda req, n: whole(etag=f'"v{n}"', cut=MB + 5)
    with pytest.raises(m.ToolError, match="no way to tell the file didn't change"):
        asyncio.run(m.upload_file_from_url("lh", "https://moving.example/w.csv"))
    assert "w.csv" not in web["written"]


def test_it_gives_up_after_tries_that_get_nowhere(web):
    web["serve"] = lambda req, n: httpx.Response(503)
    with pytest.raises(m.ToolError, match=f"broke off {m.DOWNLOAD_TRIES} times in a row.*503"):
        asyncio.run(m.upload_file_from_url("lh", "https://down.example/a.csv"))
    assert len(web["requests"]) == m.DOWNLOAD_TRIES and not web["written"]


def test_too_big_is_refused_from_its_length(web):
    web["serve"] = lambda req, n: httpx.Response(200, headers={"content-length": str(m.UPLOAD_MAX + 1)}, stream=Body(b"x"))
    with pytest.raises(m.ToolError, match="larger than 300 MB"):
        asyncio.run(m.upload_file_from_url("lh", "https://big.example/b.csv"))


def test_redirects_are_checked_on_every_hop(web):
    def serve(req, n):
        if n == 0:
            return httpx.Response(302, headers={"location": "https://mirror.example/files/c.csv"})
        return whole(data=b"a,b\n1,2\n")
    web["serve"] = serve
    got = asyncio.run(m.upload_file_from_url("lh", "https://short.example/c"))
    assert got == {"written": "Files/c", "size": 8} and "https://mirror.example/files/c.csv" in web["resolved"]


def test_a_slow_download_becomes_a_job_to_follow(web, monkeypatch):
    async def workspaces(user):
        return [{"project-id": "p"}]
    monkeypatch.setattr(m.svc, "workspaces", workspaces)

    async def go():
        gate = asyncio.Event()
        web["serve"] = lambda req, n: whole(gate=gate)
        with m.acting_as(U):
            got = await m.upload_file_from_url("lh", "https://slow.example/trades.csv.gz", wait_seconds=0)
            assert got["status"] == "running" and got["to"] == "Files/trades.csv.gz" and "get_job" in got["note"]
            j = await m.get_job(got["job"])
            assert j["status"] == "running" and j["kind"] == "download" and "MB" in j["message"]
            assert "trades.csv.gz" in j["title"] and "slow.example" in j["title"]
            gate.set()
            j = await m.get_job(got["job"], wait_seconds=10)
        return got, j
    got, j = asyncio.run(go())
    assert j["status"] == "success" and j["message"] == f"Files/trades.csv.gz written: {len(DATA):,} bytes"
    assert web["written"]["trades.csv.gz"] == DATA and j["ended"] and j["seconds"] is not None
    assert jobs.recent(["p"])[0]["id"] == got["job"]                                    # (Monitor lists it)


def test_a_failed_background_download_says_why_and_a_restart_says_so(web, monkeypatch):
    async def workspaces(user):
        return [{"project-id": "p"}]
    monkeypatch.setattr(m.svc, "workspaces", workspaces)

    async def go():
        gate = asyncio.Event()

        def serve(req, n):
            return whole(gate=gate, cut=2 * MB) if n == 0 else httpx.Response(404)
        web["serve"] = serve
        with m.acting_as(U):
            got = await m.upload_file_from_url("lh", "https://gone.example/d.csv", wait_seconds=0)
            gate.set()
            return await m.get_job(got["job"], wait_seconds=10)
    j = asyncio.run(go())
    assert j["status"] == "failed" and j["message"] == "gone.example answered 404 Not Found for https://gone.example/d.csv"
    assert "d.csv" not in web["written"]
    jid = db.x("insert into jobs (project_id, kind, title, url, status, message, who, started) values "
               "('p', 'download', 'Download e.csv', '', 'running', '1.0 MB', 'ann', ?)", time.time())
    jobs.init()                                                                         # (Studio started again)
    with m.acting_as(U):
        j = asyncio.run(m.get_job(jid))
    assert j["status"] == "interrupted" and "start it again" in j["message"]


def test_someone_elses_job_is_not_shown(web, monkeypatch):
    async def workspaces(user):
        return [{"project-id": "other"}]
    monkeypatch.setattr(m.svc, "workspaces", workspaces)
    jid = db.x("insert into jobs (project_id, kind, title, url, status, message, who, started) values "
               "('p', 'download', 'x', '', 'success', '', 'bob', ?)", time.time())
    with m.acting_as(U), pytest.raises(m.ToolError, match="no such job"):
        asyncio.run(m.get_job(jid))


def test_too_many_downloads_at_once_wait(web, monkeypatch):
    """The limit counts downloads from before they start, not only the background jobs a download becomes after
    wait_seconds (else calls sent together all start). A slot is taken before a download starts and given back when it ends: of 10 calls at once,
    5 start and 5 are told to wait; once they're done, the next one starts."""
    monkeypatch.setattr(m, "_downloading", {})
    gate = asyncio.Event
    async def go():
        g = gate()
        web["serve"] = lambda req, n: whole(gate=g)
        calls = [asyncio.create_task(m.upload_file_from_url("lh", f"https://many.example/f{i}.csv", wait_seconds=0)) for i in range(10)]
        got = await asyncio.gather(*calls, return_exceptions=True)
        refused = [x for x in got if isinstance(x, m.ToolError)]
        assert len(refused) == 10 - m.DOWNLOADS_AT_ONCE and all("downloads running" in str(x) for x in refused)
        for _ in range(50):
            await asyncio.sleep(0)
        assert len(web["requests"]) == m.DOWNLOADS_AT_ONCE
        g.set()
        while m._downloading.get("p"):
            await asyncio.sleep(0.01)
        web["serve"] = lambda req, n: whole()
        return await m.upload_file_from_url("lh", "https://many.example/last.csv")
    with m.acting_as(U):
        assert asyncio.run(go())["written"] == "Files/last.csv"
    assert m._downloading == {}
