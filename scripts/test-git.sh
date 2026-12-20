#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# A git server for the `local_git` live test: poldrix-test-git (plain HTTP, name "tester", a made-up token), on the network
# Studio tests connections on only.
#   scripts/test-git.sh start | stop
set -euo pipefail
. "$(dirname "$0")/lib/site.sh"
case "${1:-}" in
  stop) on_host 'docker rm -fv poldrix-test-git >/dev/null 2>&1 || true; echo stopped' ;;
  start) on_host TAG="$POLDRIX_IMAGE_TAG" 'bash -s' <<'REMOTE' ;;
set -euo pipefail
docker rm -fv poldrix-test-git >/dev/null 2>&1 || true
umask 077; [ -s ~/.poldrix-test-git.token ] || openssl rand -hex 16 > ~/.poldrix-test-git.token
docker run -d --name poldrix-test-git --label poldrix.role=test-source --network poldrix_testsrc -m 256m -e TOKEN="$(cat ~/.poldrix-test-git.token)" \
  --entrypoint python "ghcr.io/poldrix-org/poldrix-studio:$TAG" -u -c '
import base64, os, subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
for n in ("ws", "empty"):
    subprocess.run(["git", "init", "-q", "--bare", "--initial-branch=main", f"/srv/git/{n}.git"], check=True)
    subprocess.run(["git", "--git-dir", f"/srv/git/{n}.git", "config", "http.receivepack", "true"], check=True)
s = b"commit refs/heads/main\ncommitter x <x@x> 1 +0000\ndata 5\nstart\nM 100644 inline README.md\ndata 2\nhi\n\n"
subprocess.run(["git", "--git-dir", "/srv/git/ws.git", "fast-import", "--quiet"], input=s, check=True)
OK = "Basic " + base64.b64encode(("tester:" + os.environ["TOKEN"]).encode()).decode()
class H(BaseHTTPRequestHandler):
    def do(self):
        if self.headers.get("Authorization") != OK:
            self.send_response(401); self.send_header("WWW-Authenticate", "Basic realm=git"); self.send_header("Content-Length", "0"); self.end_headers(); return
        if self.path.startswith("/moved"):
            self.send_response(302); self.send_header("Location", "http://studio:8000/"); self.send_header("Content-Length", "0"); self.end_headers(); return
        path, _, q = self.path.partition("?")
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if self.headers.get("Content-Encoding") == "gzip":
            import gzip; body = gzip.decompress(body)
        r = subprocess.run(["/usr/lib/git-core/git-http-backend"], input=body, capture_output=True, env={"PATH": os.environ["PATH"], "GIT_PROJECT_ROOT": "/srv/git", "GIT_HTTP_EXPORT_ALL": "1", "PATH_INFO": path, "QUERY_STRING": q,
            "REQUEST_METHOD": self.command, "CONTENT_TYPE": self.headers.get("Content-Type", ""), "REMOTE_USER": "tester", "GIT_PROTOCOL": self.headers.get("Git-Protocol", ""), "HOME": "/root"})
        head, _, data = r.stdout.partition(b"\r\n\r\n")
        st = 200; hs = []
        for ln in head.decode().split("\r\n"):
            k, _, v = ln.partition(": ")
            if k.lower() == "status": st = int(v.split()[0])
            elif k: hs.append((k, v))
        self.send_response(st)
        for k, v in hs: self.send_header(k, v)
        self.send_header("Content-Length", str(len(data))); self.end_headers(); self.wfile.write(data)
    do_GET = do_POST = do
    def log_message(self, *a): pass
ThreadingHTTPServer(("", 8080), H).serve_forever()' >/dev/null
sleep 3; docker ps --filter name=poldrix-test-git --format '{{.Status}}'
REMOTE
  *) sed -n 3,6p "$0"; exit 1 ;;
esac
