#!/usr/bin/env python3
"""poldrix: Poldrix from the command line.

One file, Python 3.10+, nothing to install. It calls Studio's REST API (/api/rest, one endpoint per
MCP tool) with your personal access token (Studio > Access tokens), so it can do what you can do in
Studio, nothing more.

  poldrix login https://poldrix.example.com      store the address and a token (asked for, not echoed)
  poldrix workspaces                           your workspaces
  poldrix items <workspace>                    a workspace's items
  poldrix tables <lakehouse>                   a lakehouse's tables
  poldrix sql <lakehouse> "<query>" [--csv]    run SQL (prints a table, or CSV)
  poldrix ls <lakehouse>[:Files/<folder>]      a Files folder
  poldrix cp <src> <dst>                       copy a file to or from Files: cp a.csv sales:Files/in/a.csv, cp sales:Files/in/a.csv .
  poldrix run <workspace> <pipeline> [--wait] [-p name=value ...]
                                             run a pipeline; --wait follows it to the end
  poldrix notebook <workspace> <notebook> [--wait] [-p name=value ...]
  poldrix status <workspace> <pipeline> <run id>
  poldrix desktop <lakehouse> [--write]        set up rclone and the aws command for a lakehouse's Files
                                             (then: rclone mount poldrix-<lakehouse>: ~/files, rclone copy, aws s3 ...)
  poldrix creds <lakehouse> [--write]          S3 credentials for its Files, for six hours (what those tools call)
  poldrix call <endpoint> [name=value ...]     any endpoint (values are JSON when they parse: n=5, flag=true)
  poldrix endpoints [word]                     the endpoints there are

Settings: ~/.config/poldrix/config.json (written by login, only you can read it), or POLDRIX_URL and
POLDRIX_TOKEN in the environment (they win). Exit status: 0 ok, 1 the call failed, 2 wrong use.
"""
import argparse
import csv
import getpass
import http.client
import json
import os
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

CONFIG = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "poldrix" / "config.json"
VERSION = "1"
CHUNK = 1 << 20


class Failed(Exception):
    pass


def settings() -> tuple[str, str]:
    url, token = os.environ.get("POLDRIX_URL", ""), os.environ.get("POLDRIX_TOKEN", "")
    if not (url and token) and CONFIG.exists():
        try:
            c = json.loads(CONFIG.read_text())
        except (OSError, ValueError):
            raise Failed(f"{CONFIG} can't be read. Run poldrix login again.") from None
        url, token = url or c.get("url", ""), token or c.get("token", "")
    if not url or not token:
        raise Failed("Not signed in. Run: poldrix login <Studio's address> (or set POLDRIX_URL and POLDRIX_TOKEN).")
    return url.rstrip("/"), token


def _request(method: str, path: str, body: bytes | None = None, headers: dict | None = None, stream=False, timeout=120):
    url, token = settings()
    req = urllib.request.Request(url + path, data=body, method=method,
                                 headers={"Authorization": f"Bearer {token}", "User-Agent": f"poldrix-cli/{VERSION}", **(headers or {})})
    try:
        r = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        text = e.read().decode(errors="replace")
        try:
            msg = json.loads(text).get("error") or json.loads(text).get("detail") or text
        except ValueError:
            msg = text
        if e.code == 401:
            raise Failed(f"The token isn't valid (revoked, or expired after 30 days unused?). Make one at {url}/tokens, "
                         f"then run: poldrix login {url}") from None
        if e.code == 404 and path.startswith("/api/rest/") and "/files/" not in path:
            raise Failed(f"{msg} Find the right name with: poldrix endpoints <word>") from None
        raise Failed(str(msg)[:2000]) from None
    except urllib.error.URLError as e:
        raise Failed(f"Can't reach {url}: {e.reason}") from None
    return r if stream else r.read()


def call(name: str, **args):
    out = _request("POST", f"/api/rest/{urllib.parse.quote(name)}", json.dumps(args).encode(), {"Content-Type": "application/json"})
    return json.loads(out or b"{}")


# ── printing ──────────────────────────────────────────────────────────────

def table(rows: list[list], head: list[str]):
    if not rows:
        print("(none)")
        return
    cells = [[("" if v is None else str(v)).replace("\n", " ") for v in r] for r in rows]
    width = shutil.get_terminal_size((120, 20)).columns
    w = [min(max(len(h), *(len(r[i]) for r in cells)), 60) for i, h in enumerate(head)]
    while sum(w) + 2 * len(w) > width and max(w) > 8:
        w[w.index(max(w))] -= 1
    fit = lambda s, n: s if len(s) <= n else s[:n - 1] + "…"          # noqa: E731
    print("  ".join(fit(h, w[i]).ljust(w[i]) for i, h in enumerate(head)).rstrip())
    print("  ".join("-" * x for x in w))
    for r in cells:
        print("  ".join(fit(v, w[i]).ljust(w[i]) for i, v in enumerate(r)).rstrip())


def show(x):
    print(json.dumps(x, indent=2, ensure_ascii=False))


# ── commands ──────────────────────────────────────────────────────────────

def cmd_login(a):
    url = a.url.rstrip("/")
    if not url.startswith(("https://", "http://")):
        url = "https://" + url
    host = urllib.parse.urlsplit(url).hostname or ""
    if url.startswith("http://") and host not in ("localhost", "127.0.0.1", "::1"):
        raise Failed("Use the https:// address: over http the token would travel in the clear.")
    token = os.environ.get("POLDRIX_TOKEN") or getpass.getpass("Personal access token (Studio > Access tokens): ").strip()
    if not token:
        raise Failed("No token given. Make one in Studio > Access tokens.")
    os.environ["POLDRIX_URL"], os.environ["POLDRIX_TOKEN"] = url, token
    me = call("whoami")
    CONFIG.parent.mkdir(parents=True, exist_ok=True)
    _write_private(CONFIG, json.dumps({"url": url, "token": token}))
    print(f"Signed in to {url} as {me.get('username')}. Settings in {CONFIG}.")


def cmd_logout(_):
    if CONFIG.exists():
        CONFIG.unlink()
    print("Forgotten. (The token itself still works until you revoke it in Studio > Access tokens.)")


def cmd_workspaces(_):
    ws = call("list_workspaces")["workspaces"]
    table([[w["name"], "yes" if w["writable"] else "", w["id"]] for w in ws], ["Workspace", "Can change", "Id"])


def cmd_items(a):
    w = call("get_workspace", workspace=a.workspace)
    items = w.get("items") or []
    table([[i.get("type", ""), i.get("name", ""), i.get("detail", "")] for i in items], ["Type", "Name", "Detail"])


def cmd_tables(a):
    t = call("list_tables", lakehouse=a.lakehouse)
    rows = [[s.get("schema", ""), x.get("name", ""), x.get("kind", "")] for s in (t.get("schemas") or []) for x in (s.get("tables") or [])]
    table(rows, ["Schema", "Table", "Kind"])


def cmd_sql(a):
    r = call("run_sql", lakehouse=a.lakehouse, sql=a.query, max_rows=a.max_rows)
    cols, rows = r.get("columns") or [], r.get("rows") or []
    if a.csv:
        w = csv.writer(sys.stdout)
        w.writerow(cols)
        w.writerows(rows)
    else:
        table(rows, cols)
        if r.get("truncated"):
            print(f"(the first {len(rows)} rows; --max-rows for more)", file=sys.stderr)


def _remote(spec: str) -> tuple[str, str] | None:
    """lakehouse:Files/path -> (lakehouse, path under Files/)."""
    if ":" not in spec or spec.startswith(("/", ".")) or (len(spec) > 1 and spec[1] == ":" and spec[0].isalpha() and os.name == "nt"):
        return None
    lh, _, path = spec.partition(":")
    return lh, path.removeprefix("Files").lstrip("/")


def cmd_ls(a):
    lh, path = _remote(a.where) or (a.where, "")
    r = call("list_files", lakehouse=lh, path=path)
    table([[e.get("name", "") + ("/" if e.get("dir") else ""), "" if e.get("dir") else f"{e.get('size') or 0:,}", e.get("modified") or ""]
           for e in r.get("entries") or []], [r.get("path", "Files/"), "Size", "Modified"])


def cmd_cp(a):
    src, dst = _remote(a.src), _remote(a.dst)
    if bool(src) == bool(dst):
        raise Failed("Copy between this computer and a lakehouse: one side is <lakehouse>:Files/<path>.")
    if dst:                                          # up
        p = Path(a.src)
        if not p.is_file():
            raise Failed(f"{a.src} isn't a file on this computer.")
        lh, path = dst
        if not path or path.endswith("/"):
            path += p.name
        size = p.stat().st_size

        class Body:                                   # streamed, with the length known
            def __init__(self):
                self.f, self.done = p.open("rb"), 0

            def read(self, n=-1):
                b = self.f.read(CHUNK if n is None or n < 0 else n)
                self.done += len(b)
                if sys.stderr.isatty():
                    print(f"\r{self.done * 100 // max(size, 1)}%", end="", file=sys.stderr, flush=True)
                return b
        _request("PUT", f"/api/rest/files/{urllib.parse.quote(lh)}/{urllib.parse.quote(path)}", Body(),
                 {"Content-Type": "application/octet-stream", "Content-Length": str(size)}, timeout=3600)
        if sys.stderr.isatty():
            print("\r", end="", file=sys.stderr)
        print(f"{a.src} -> {lh}:Files/{path} ({size:,} bytes)")
    else:                                            # down
        lh, path = src
        if not path or path.endswith("/"):
            raise Failed("Name a file: <lakehouse>:Files/<folder>/<file>.")
        out = Path(a.dst)
        if out.is_dir() or a.dst.endswith(("/", os.sep)):
            out = out / Path(path).name
        if not out.parent.is_dir():
            raise Failed(f"There's no folder {out.parent} on this computer.")
        r = _request("GET", f"/api/rest/files/{urllib.parse.quote(lh)}/{urllib.parse.quote(path)}", stream=True, timeout=3600)
        want = int(r.headers.get("Content-Length") or -1)
        n, tmp = 0, out.with_name(out.name + ".part")
        try:
            with tmp.open("wb") as f:
                while chunk := r.read(CHUNK):
                    f.write(chunk)
                    n += len(chunk)
            if want >= 0 and n != want:
                raise Failed(f"The download broke off after {n:,} of {want:,} bytes. Try again.")
            tmp.replace(out)
        except (OSError, http.client.HTTPException) as e:
            raise Failed(f"The download broke off ({e}). Try again.") from None
        finally:
            if tmp.exists():
                tmp.unlink()
        print(f"{lh}:Files/{path} -> {out} ({n:,} bytes)")


LAKEHOUSE = __import__("re").compile(r"^[a-z][a-z0-9_]{1,40}$")
CACHE = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "poldrix"


def _lakehouse(name: str) -> str:
    if not LAKEHOUSE.match(name or ""):
        raise Failed(f"{name!r} isn't a lakehouse name (lowercase letters, digits and _).")
    return name


def _creds(lakehouse: str, write: bool) -> dict:
    """Six-hour credentials, kept (only you can read them) until ten minutes before they run out: the aws command asks
    for them before every command."""
    from datetime import datetime, timedelta, timezone
    url, _ = settings()
    import hashlib
    key = CACHE / f"creds-{hashlib.sha256(url.encode()).hexdigest()[:12]}-{_lakehouse(lakehouse)}-{'w' if write else 'r'}.json"
    try:
        c = json.loads(key.read_text())
        if datetime.fromisoformat(c["expiration"]) - timedelta(minutes=10) > datetime.now(timezone.utc):
            return c
    except (OSError, ValueError, KeyError):
        pass
    c = json.loads(_request("GET", f"/api/rest/files-credentials/{urllib.parse.quote(lakehouse, safe='')}" + ("?write=true" if write else "")))
    try:
        CACHE.mkdir(parents=True, exist_ok=True, mode=0o700)
        _write_private(key, json.dumps(c))
    except OSError:
        pass
    return c


def cmd_creds(a):
    """credential_process output (AWS SDKs, the aws command, rclone): https://docs.aws.amazon.com/sdkref/latest/guide/feature-process-credentials.html"""
    c = _creds(a.lakehouse, a.write)
    if a.env:
        for k, v in (("AWS_ACCESS_KEY_ID", c["access_key_id"]), ("AWS_SECRET_ACCESS_KEY", c["secret_access_key"]),
                     ("AWS_SESSION_TOKEN", c["session_token"]), ("AWS_ENDPOINT_URL", c["endpoint"]), ("AWS_REGION", c["region"])):
            print(f"export {k}={v}")
        print(f"# {c['url']} until {c['expiration']}", file=sys.stderr)
        return
    print(json.dumps({"Version": 1, "AccessKeyId": c["access_key_id"], "SecretAccessKey": c["secret_access_key"],
                      "SessionToken": c["session_token"], "Expiration": c["expiration"]}))


def _write_private(path: Path, text: str):
    """Write a file only you can read, whole or not at all (a temporary file beside it, then renamed)."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)


def _section(path: Path, name: str, values: dict, ours: str = "") -> str:
    """Put [name] with these values into an ini file (aws config, rclone.conf). Only that section's lines change: the rest of
    the file, comments included, stays as it was. `ours`: refuse to replace a section of that name that Poldrix didn't make
    (it has this marker as a comment line). Returns "added", "updated" or "same"."""
    text = path.read_text(encoding="utf-8") if path.exists() else ""
    lines = text.splitlines()
    head = f"[{name}]"
    start = next((i for i, ln in enumerate(lines) if ln.strip() == head), None)
    body = [head] + ([f"# {ours}"] if ours else [])
    for k, v in values.items():
        body += [f"{k} = {v}"] if "\n" not in v else [f"{k} ="] + [f"  {x}" for x in v.split("\n") if x]
    if start is None:
        out, what = lines + ([""] if lines and lines[-1].strip() else []) + body, "added"
    else:
        end = next((i for i in range(start + 1, len(lines)) if lines[i].lstrip().startswith("[")), len(lines))
        old = lines[start:end]
        while old and not old[-1].strip():
            old, end = old[:-1], end - 1
        if old == body:
            return "same"
        if ours and f"# {ours}" not in old:
            raise Failed(f"{path} has its own [{name}] already; poldrix leaves it alone. Remove or rename it first.")
        out, what = lines[:start] + body + lines[end:], "updated"
    path.parent.mkdir(parents=True, exist_ok=True)
    _write_private(path, "\n".join(out) + "\n")
    return what


def _quote(p: str) -> str:
    if os.name == "nt":
        return f'"{p}"'
    import shlex
    return shlex.quote(p)


def cmd_desktop(a):
    lh = _lakehouse(a.lakehouse)
    c = _creds(lh, a.write)                          # (checks the access now, not at the first mount)
    me = Path(__file__).resolve()
    if not me.is_file():
        raise Failed("Run poldrix from its file (poldrix.py) for this: rclone and aws will call that file.")
    process = f"{_quote(sys.executable)} {_quote(str(me))} creds {lh}" + (" --write" if a.write else "")
    profile = f"poldrix-{lh}"
    aws = Path(os.environ.get("AWS_CONFIG_FILE") or Path.home() / ".aws" / "config")
    rconf = Path(os.environ.get("RCLONE_CONFIG") or (Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "rclone" / "rclone.conf"))
    mark = "made by poldrix desktop: poldrix desktop changes it, keep your own settings elsewhere"
    aws_values = {"credential_process": process, "region": c["region"], "endpoint_url": c["endpoint"], "s3": "\naddressing_style = path"}
    s3_remote = {"type": "s3", "provider": "Other", "env_auth": "true", "profile": profile, "endpoint": c["endpoint"],
                 "region": c["region"], "force_path_style": "true", "no_check_bucket": "true"}
    alias = {"type": "alias", "remote": f"{profile}-s3:{c['bucket']}/{c['prefix'].rstrip('/')}"}
    if a.print:
        print(f"# {aws}\n[profile {profile}]")
        for k, v in aws_values.items():
            print(f"{k} = {v}".replace("\n", "\n  "))
        print(f"\n# {rconf}\n[{profile}-s3]")
        print("\n".join(f"{k} = {v}" for k, v in s3_remote.items()))
        print(f"\n[{profile}]\n" + "\n".join(f"{k} = {v}" for k, v in alias.items()))
        return
    try:
        _section(aws, f"profile {profile}", aws_values, mark)
        _section(rconf, f"{profile}-s3", s3_remote, mark)
        _section(rconf, profile, alias, mark)
    except (OSError, UnicodeDecodeError) as e:
        raise Failed(f"Couldn't write the settings: {e}") from None
    print(f"""Set up {lh}'s Files ({'read and write' if a.write else 'read only'}): the rclone remote "{profile}:" and the aws profile "{profile}".
Credentials come from poldrix when they're needed, six hours at a time, with your token.

  rclone ls {profile}:                      the files
  rclone copy ./data {profile}:landing      a folder up ({profile}:landing is Files/landing)
  rclone mount {profile}: ~/{lh}-files      as a folder (macOS: macFUSE; Windows: WinFsp, and a drive letter: rclone mount {profile}: X:)
  aws s3 ls {c['url']} --profile {profile} --endpoint-url {c['endpoint']}

(AWS_ACCESS_KEY_ID and the like in your shell win over the profile for rclone: unset them first.
Shortcut folders of the lakehouse don't show here; open their source.)
""")


def _params(lst) -> dict:
    out = {}
    for x in lst or []:
        k, sep, v = x.partition("=")
        if not sep:
            raise Failed(f"Parameters are -p name=value (e.g. -p day=2026-01-01); got {x!r}.")
        out[k] = v
    return out


def _next(r: dict, workspace: str) -> str:
    return f'poldrix status "{workspace}" {r.get("pipeline_id")} {r.get("run_id")}'


def _follow(r: dict, workspace: str, deadline_s: int) -> int:
    print(f"{r.get('pipeline')}: run {r.get('run_id')} {str(r.get('status', '')).lower()}  {r.get('url', '')}")
    end, misses = time.time() + deadline_s, 0
    while not r.get("done"):                         # (the server says when a run is over, whatever its status is called)
        if time.time() > end:
            print(f"Still {str(r.get('status')).lower()} after {deadline_s // 60} minutes. Look again with: {_next(r, workspace)}", file=sys.stderr)
            return 1
        try:
            r = call("get_run", workspace=workspace, pipeline=r["pipeline_id"], run_id=r["run_id"], wait_seconds=45)
            misses = 0
        except Failed:
            misses += 1                              # (a hiccup of the network: a few are fine)
            if misses >= 5:
                raise
            time.sleep(10)
    ok = str(r.get("status", "")).upper() == "SUCCESS"
    print("succeeded" if ok else str(r.get("status", "")).lower())
    if not ok:
        for line in (r.get("log") or [])[-15:]:
            print("  " + (line if isinstance(line, str) else json.dumps(line)), file=sys.stderr)
    return 0 if ok else 1


def _started(r: dict, workspace: str):
    print(f"run {r['run_id']} {str(r.get('status', '')).lower()}  {r.get('url', '')}\nFollow it with: {_next(r, workspace)}")


def cmd_run(a):
    r = call("run_pipeline", workspace=a.workspace, pipeline=a.pipeline, parameters=_params(a.p))
    return _follow(r, a.workspace, a.timeout * 60) if a.wait else _started(r, a.workspace)


def cmd_notebook(a):
    r = call("run_notebook", workspace=a.workspace, notebook=a.notebook, wait_seconds=0, parameters=_params(a.p))
    return _follow(r, a.workspace, a.timeout * 60) if a.wait else _started(r, a.workspace)


def cmd_status(a):
    show(call("get_run", workspace=a.workspace, pipeline=a.pipeline, run_id=a.run_id))


def cmd_impact(a):
    res = call("column_impact", target=a.target, max_depth=a.max_depth)
    if a.json:
        show(res)
    elif a.markdown:
        print(res.get("markdown", ""))
    else:
        print(res.get("summary", ""))
        if res.get("downstream_columns"):
            print("\nDownstream columns:")
            table([[f"{d['table']}.{d['column']}", d["hop"], d["kind"], " -> ".join(d["path"])]
                   for d in res["downstream_columns"]], ["Column", "Hop", "Kind", "Path"])
        if res.get("downstream_tables_unparsed"):
            print("\nRead the whole table, or in a way that can't be followed (review):")
            table([[u["table"], u["hop"], u["via"]] for u in res["downstream_tables_unparsed"]], ["Table", "Hop", "Via"])
        if res.get("semantic_models"):
            print("\nSemantic models:")
            table([[s["name"], s["item_kind"], s["item_name"], s["source_column"], "yes" if s["certified"] else "no"]
                   for s in res["semantic_models"]], ["Model", "Type", "Item", "Source", "Certified"])
        if res.get("data_products"):
            print("\nPublished data products:")
            table([[p["name"], p["table"], "yes" if p["certified"] else "no", p.get("owner") or ""]
                   for p in res["data_products"]], ["Product", "Table", "Certified", "Owner"])
        if res.get("data_agents"):
            print("\nData agents:")
            table([[ag["name"], "yes" if ag["certified_only"] else "no", ag["via"]]
                   for ag in res["data_agents"]], ["Agent", "Certified-only", "Dependency"])
        if res.get("quality_checks"):
            print("\nData quality checks:")
            table([[q["table"], q["kind"], q["description"]]
                   for q in res["quality_checks"]], ["Table", "Kind", "Check"])
    sev = res.get("severity", "none")
    if a.fail_on_any and sev in ("breaking", "warning"):
        return 2
    if a.fail_on_breaking and sev == "breaking":
        return 2
    return 0


def _value(v: str):
    try:
        return json.loads(v)
    except ValueError:
        return v


def cmd_call(a):
    args = {}
    for x in a.args:
        k, sep, v = x.partition("=")
        if not sep:
            raise Failed(f"Arguments are name=value (e.g. lakehouse=sales); got {x!r}.")
        args[k] = _value(v)
    show(call(a.endpoint, **args))


def cmd_endpoints(a):
    spec = json.loads(_request("GET", "/api/rest/openapi.json"))
    rows = []
    for path, ops in sorted(spec["paths"].items()):
        for m, op in ops.items():
            if m in ("get", "post", "put") and (not a.word or a.word.lower() in (path + op.get("summary", "")).lower()):
                rows.append([op.get("operationId", ""), op.get("summary", "")])
    table(rows, ["Endpoint", "What it does"])


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="poldrix", description="Poldrix from the command line.",
                                 epilog="Settings: poldrix login, or POLDRIX_URL and POLDRIX_TOKEN.")
    ap.add_argument("--version", action="version", version=f"poldrix {VERSION}")
    sub = ap.add_subparsers(dest="cmd", required=True, metavar="command")
    s = sub.add_parser("login", help="store the Studio address and a token"); s.add_argument("url"); s.set_defaults(fn=cmd_login)
    sub.add_parser("logout", help="forget the stored address and token").set_defaults(fn=cmd_logout)
    sub.add_parser("workspaces", help="your workspaces").set_defaults(fn=cmd_workspaces)
    s = sub.add_parser("items", help="a workspace's items"); s.add_argument("workspace"); s.set_defaults(fn=cmd_items)
    s = sub.add_parser("tables", help="a lakehouse's tables"); s.add_argument("lakehouse"); s.set_defaults(fn=cmd_tables)
    s = sub.add_parser("sql", help="run SQL on a lakehouse"); s.add_argument("lakehouse"); s.add_argument("query")
    s.add_argument("--csv", action="store_true", help="CSV instead of a table"); s.add_argument("--max-rows", type=int, default=200, help="rows at most (default 200)"); s.set_defaults(fn=cmd_sql)
    s = sub.add_parser("ls", help="a Files folder: <lakehouse>[:Files/<folder>]"); s.add_argument("where"); s.set_defaults(fn=cmd_ls)
    s = sub.add_parser("cp", help="copy a file to or from <lakehouse>:Files/<path>"); s.add_argument("src"); s.add_argument("dst"); s.set_defaults(fn=cmd_cp)
    for name, fn, what in (("run", cmd_run, "pipeline"), ("notebook", cmd_notebook, "notebook")):
        s = sub.add_parser(name, help=f"run a {what}"); s.add_argument("workspace"); s.add_argument(what)
        s.add_argument("--wait", action="store_true", help="follow the run to its end (exit 1 if it fails)")
        s.add_argument("--timeout", type=int, default=120, help="minutes --wait follows it at most (default 120)")
        s.add_argument("-p", action="append", metavar="name=value", help="a parameter value (repeatable)"); s.set_defaults(fn=fn)
    s = sub.add_parser("status", help="a run's status"); s.add_argument("workspace"); s.add_argument("pipeline"); s.add_argument("run_id"); s.set_defaults(fn=cmd_status)
    s = sub.add_parser("impact", help="downstream column blast radius (lakehouse.schema.table[.column])")
    s.add_argument("target", help="lakehouse.schema.table.column (or lakehouse.schema.table)")
    s.add_argument("--max-depth", type=int, default=10, help="maximum lineage hops (default 10)")
    s.add_argument("--json", action="store_true", help="emit raw JSON report")
    s.add_argument("--markdown", action="store_true", help="emit GitHub PR-ready Markdown")
    s.add_argument("--fail-on-breaking", action="store_true", help="exit 2 if published products, certified models, or agents break")
    s.add_argument("--fail-on-any", action="store_true", help="exit 2 if any downstream consumer is affected")
    s.set_defaults(fn=cmd_impact)
    s = sub.add_parser("desktop", help="set up rclone and aws for a lakehouse's Files"); s.add_argument("lakehouse")
    s.add_argument("--write", action="store_true", help="read and write (contributors), not only read")
    s.add_argument("--print", action="store_true", help="only show what it would write"); s.set_defaults(fn=cmd_desktop)
    s = sub.add_parser("creds", help="S3 credentials for a lakehouse's Files, for six hours"); s.add_argument("lakehouse")
    s.add_argument("--write", action="store_true", help="read and write (contributors)")
    s.add_argument("--env", action="store_true", help="as shell exports, not credential_process JSON"); s.set_defaults(fn=cmd_creds)
    s = sub.add_parser("call", help="call any endpoint: call <endpoint> name=value ..."); s.add_argument("endpoint"); s.add_argument("args", nargs="*"); s.set_defaults(fn=cmd_call)
    s = sub.add_parser("endpoints", help="the endpoints there are"); s.add_argument("word", nargs="?"); s.set_defaults(fn=cmd_endpoints)
    a = ap.parse_args(argv)
    try:
        return a.fn(a) or 0
    except Failed as e:
        print(f"poldrix: {e}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
