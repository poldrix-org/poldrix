"""poldrix-test-api: a small REST API for the REST copy tests (scripts/test-fixtures.sh; e2e rest_sftp). Bearer token = $PW.

  GET /v1/orders?page=N&per_page=M      25 orders, page by page (1-based); nested customer, tags as a list
  GET /v1/cursor?cursor=C               {"data": [...10], "meta": {"next": C | null}}
  GET /v1/link?page=N                   a list; Link: <…page=N+1>; rel="next"; the last page's next is on another host
  GET /v1/busy                          429 with Retry-After: 1 every other call, then the orders' first page
  GET /v1/key?api_key=$PW               the orders' first page, with the key in the query instead of the header
"""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

PW = os.environ.get("PW", "")
ORDERS = [{"id": i, "amount": round(i * 1.5, 2), "customer": {"name": f"c{i % 4}", "city": ["Delft", "Gouda", "Breda"][i % 3]},
           "tags": ["a", "b"][: i % 3]} for i in range(1, 26)]
calls = {"busy": 0}


class H(BaseHTTPRequestHandler):
    def answer(self, code, body, headers=None):
        raw = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        u = urlsplit(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        if u.path == "/v1/key":
            if q.get("api_key") != PW:
                return self.answer(401, {"error": "key"})
            return self.answer(200, ORDERS[:10])
        if self.headers.get("Authorization") != f"Bearer {PW}":
            return self.answer(401, {"error": "token"})
        if u.path == "/v1/orders":
            page, per = int(q.get("page", 1)), int(q.get("per_page", 10))
            return self.answer(200, {"data": ORDERS[(page - 1) * per: page * per], "page": page})
        if u.path == "/v1/cursor":
            start = int(q.get("cursor") or 0)
            nxt = start + 10 if start + 10 < len(ORDERS) else None
            return self.answer(200, {"data": ORDERS[start: start + 10], "meta": {"next": None if nxt is None else str(nxt)}})
        if u.path == "/v1/link":
            page = int(q.get("page", 1))
            nxt = f"http://{self.headers.get('Host')}/v1/link?page={page + 1}" if page < 3 else "http://elsewhere.invalid/v1/link?page=4"
            return self.answer(200, ORDERS[(page - 1) * 10: page * 10], {"Link": f'<{nxt}>; rel="next"'})
        if u.path == "/v1/busy":
            calls["busy"] += 1
            if calls["busy"] % 2:
                return self.answer(429, {"error": "slow down"}, {"Retry-After": "1"})
            return self.answer(200, {"data": ORDERS[:10]})
        return self.answer(404, {"error": "no such path"})

    def log_message(self, *a):
        pass


ThreadingHTTPServer(("", 8080), H).serve_forever()
