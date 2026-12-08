"""Sentinel dashboard: local web UI over the telemetry and session logs.

Tails telemetry.jsonl (C++ listener) and sessions.jsonl (orchestrator),
aggregates them in memory, and serves:

    GET /             dashboard page
    GET /api/state    aggregated JSON (polled by the page every second)

Binds to 127.0.0.1 only. Standard library only.

    python dashboard.py --telemetry ..\\cpp\\telemetry.jsonl --sessions sessions.jsonl
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent


class LogTail:
    """Incrementally reads new complete lines from a growing JSONL file."""

    def __init__(self, path: Path):
        self.path = path
        self.offset = 0
        self.partial = b""

    def read_new(self) -> list[dict]:
        if not self.path.exists():
            return []
        size = self.path.stat().st_size
        if size < self.offset:                 # file was truncated / rotated
            self.offset, self.partial = 0, b""
        with self.path.open("rb") as f:
            f.seek(self.offset)
            data = f.read()
            self.offset = f.tell()
        data = self.partial + data
        *lines, self.partial = data.split(b"\n")
        out = []
        for ln in lines:
            try:
                out.append(json.loads(ln))
            except ValueError:
                continue
        return out


def _epoch(ts: str) -> float:
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
    except (ValueError, AttributeError):
        return time.time()


class State:
    def __init__(self, telemetry: Path, sessions: Path):
        self.tails = [LogTail(telemetry), LogTail(sessions)]
        self.lock = threading.Lock()
        self.hosts: dict[str, dict] = {}
        self.open_conns: dict[int, dict] = {}
        self.active_sessions: dict[str, dict] = {}
        self.recent_sessions: deque = deque(maxlen=50)
        self.feed: deque = deque(maxlen=200)
        self.minutes: dict[int, dict] = {}     # epoch-minute -> counts
        self.totals = {"connections": 0, "tarpit_sessions": 0, "bytes_served": 0, "seconds_held": 0.0}
        self.listeners: list[dict] = []
        self.orchestrator_up = False

    def _host(self, ip: str) -> dict:
        return self.hosts.setdefault(ip, {"ip": ip, "connections": 0, "bytes": 0, "deltas": [], "mean": None,
                                          "variance": None, "class": "insufficient", "tarpit": False,
                                          "last_seen": 0, "sessions": 0})

    def _bucket(self, t: float) -> dict:
        return self.minutes.setdefault(int(t // 60), {"connections": 0, "tarpit": 0})

    def ingest(self) -> None:
        for tail in self.tails:
            for e in tail.read_new():
                with self.lock:
                    self._apply(e)

    def _apply(self, e: dict) -> None:
        ev, ts = e.get("event"), _epoch(e.get("ts", ""))
        ip = e.get("ip")
        if ev == "listen":
            self.listeners.append({"addr": e.get("addr"), "port": e.get("port")})
        elif ev == "orchestrator_listen":
            self.orchestrator_up = True
        elif ev == "connect":
            h = self._host(ip); h["connections"] += 1; h["last_seen"] = ts
            self.open_conns[e["conn"]] = {"conn": e["conn"], "ip": ip, "port": e.get("port"), "mode": "observing", "since": ts}
            self.totals["connections"] += 1
            self._bucket(ts)["connections"] += 1
        elif ev == "cadence":
            h = self._host(ip); h["last_seen"] = ts
            h.update(mean=e.get("mean"), variance=e.get("variance"), deltas=e.get("deltas", []),
                     bytes=e.get("bytes", h["bytes"]), **{"class": e.get("class")})
        elif ev == "tarpit_enter":
            self._host(ip)["tarpit"] = True
        elif ev in ("handoff", "tarpit_active"):
            c = self.open_conns.get(e.get("conn"))
            if c: c["mode"] = "tarpit"
        elif ev == "close":
            self.open_conns.pop(e.get("conn"), None)
        elif ev == "evict":
            pass
        elif ev == "session_start":
            self.active_sessions[e["sid"]] = {**e, "start": ts}
            self.totals["tarpit_sessions"] += 1
            self._bucket(ts)["tarpit"] += 1
            if ip: self._host(ip)["sessions"] += 1
        elif ev == "session_end":
            self.active_sessions.pop(e.get("sid"), None)
            self.totals["bytes_served"] += e.get("bytes_out", 0)
            self.totals["seconds_held"] += e.get("duration_s", 0.0)
            self.recent_sessions.appendleft(e)
        if ev not in ("cadence",) or e.get("class") == "automated":
            self.feed.appendleft(e)

    def snapshot(self) -> dict:
        now = time.time()
        with self.lock:
            cur = int(now // 60)
            timeline = [{"minute": m * 60, **self.minutes.get(m, {"connections": 0, "tarpit": 0})}
                        for m in range(cur - 59, cur + 1)]
            hosts = sorted(self.hosts.values(), key=lambda h: h["last_seen"], reverse=True)[:100]
            active = [{**s, "elapsed_s": round(now - s["start"], 1)} for s in self.active_sessions.values()]
            return {
                "now": now,
                "listeners": self.listeners[-16:],
                "orchestrator_seen": self.orchestrator_up,
                "totals": {**self.totals, "hosts": len(self.hosts),
                           "tarpitted_hosts": sum(1 for h in self.hosts.values() if h["tarpit"]),
                           "open_connections": len(self.open_conns), "active_sessions": len(active)},
                "thresholds": {"mean_min": 1.5, "mean_max": 4.5, "variance_max": 0.25},
                "hosts": hosts,
                "active_sessions": active,
                "recent_sessions": list(self.recent_sessions)[:25],
                "feed": list(self.feed)[:80],
                "timeline": timeline,
            }


def make_handler(state: State):
    page = (HERE / "dashboard.html").read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):   # keep the console quiet
            pass

        def _send(self, code: int, body: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path in ("/", "/index.html"):
                self._send(200, page, "text/html; charset=utf-8")
            elif self.path == "/api/state":
                self._send(200, json.dumps(state.snapshot()).encode(), "application/json")
            else:
                self._send(404, b"not found", "text/plain")

    return Handler


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--telemetry", default="telemetry.jsonl")
    ap.add_argument("--sessions", default="sessions.jsonl")
    ap.add_argument("--port", type=int, default=9901)
    args = ap.parse_args()

    state = State(Path(args.telemetry), Path(args.sessions))

    def poll():
        while True:
            state.ingest()
            time.sleep(0.5)

    threading.Thread(target=poll, daemon=True).start()
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(state))
    print(f"dashboard: http://127.0.0.1:{args.port}/", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
