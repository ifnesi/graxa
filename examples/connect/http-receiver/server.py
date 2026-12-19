"""Demo endpoint for the Connect HTTP Sink (Python standard library only).

POST /messages        stores a message (the last 200 are kept)
POST /fail?count=N    the next N POST /messages return HTTP 500 (to try delivery failures)
GET  /api/state       counters, pending failures and messages (newest first), for the page
GET  /count           counters since start: attempted, failed, accepted
GET  /                the page (index.html)
"""
import json
import pathlib
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PAGE = (pathlib.Path(__file__).parent / "index.html").read_bytes()
lock = threading.Lock()
messages = deque(maxlen=200)
counts = {"attempted": 0, "failed": 0, "accepted": 0}
state = {"fail_next": 0, "next_id": 1}


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        url = urlparse(self.path)
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if url.path == "/fail":
            try:
                count = max(0, int(parse_qs(url.query).get("count", ["1"])[0]))
            except ValueError:
                return self.json(400, {"error": "count must be a whole number"})
            with lock:
                state["fail_next"] = count
            return self.json(200, {"fail_next": count})
        if url.path != "/messages":
            return self.json(404, {"error": "not found"})
        text = body.decode("utf-8", "replace")
        try:
            value = json.loads(text)
        except ValueError:
            value = text
        with lock:   # only state changes under the lock; replies are written after it
            counts["attempted"] += 1
            fail = state["fail_next"] > 0
            if fail:
                state["fail_next"] -= 1
                counts["failed"] += 1
            else:
                counts["accepted"] += 1
                messages.appendleft({"id": state["next_id"], "receivedAt": int(time.time() * 1000), "body": value})
                state["next_id"] += 1
        if fail:
            return self.json(500, {"error": "failing on purpose (POST /fail)"})
        self.json(200, {"accepted": True})

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/count":
            with lock:
                snapshot = dict(counts)
            return self.json(200, snapshot)
        if path == "/api/state":
            with lock:   # a snapshot; serialised and sent after the lock is released
                snapshot = {"counts": dict(counts), "failNext": state["fail_next"], "messages": list(messages)}
            return self.json(200, snapshot)
        if path in ("/", "/index.html"):
            return self.send(200, PAGE, "text/html; charset=utf-8")
        self.json(404, {"error": "not found"})

    def json(self, status, value):
        self.send(status, json.dumps(value, ensure_ascii=False).encode(), "application/json")

    def send(self, status, data, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 5000), Handler).serve_forever()
