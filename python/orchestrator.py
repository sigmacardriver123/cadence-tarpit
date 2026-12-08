"""Sentinel deception orchestrator.

Accepts tarpit hand-offs from the C++ listener on a loopback port. Each hand-off
starts with one header line:

    SENTINEL/1 {"conn":..,"ip":"..","local_port":..,"mean":..,"variance":..,...}\n

followed by the relayed client byte stream. The orchestrator picks a responder
(HTTP 500 streamer for HTTP clients, terminal simulator otherwise), enforces
global and per-session limits, and writes a JSONL session log that the dashboard
reads.

    python orchestrator.py --port 9900 --log sessions.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from responders import Http500Streamer, Limits, Session, TerminalSimulator

HEADER = b"SENTINEL/1 "
HTTP_METHODS = (b"GET ", b"POST ", b"HEAD ", b"PUT ", b"DELETE ", b"OPTIONS ", b"PATCH ", b"CONNECT ")
LOOPBACK = {"127.0.0.1", "::1"}


class Orchestrator:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.sem = asyncio.Semaphore(args.max_sessions)
        self.log_path = Path(args.log)
        self.limits = Limits(max_duration_s=args.max_duration, max_bytes_out=args.max_bytes)
        self.http = Http500Streamer()
        self.term = TerminalSimulator()
        self.terminal_ports = set(args.terminal_ports)

    def log(self, event: str, **fields) -> None:
        rec = {"ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), "event": event, **fields}
        line = json.dumps(rec, separators=(",", ":"))
        print(line, flush=True)
        with self.log_path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername") or ("?", 0)
        if peer[0] not in LOOPBACK:          # only the local C++ listener may hand off
            writer.close()
            return
        try:
            raw = await asyncio.wait_for(reader.readuntil(b"\n"), 5)
            if not raw.startswith(HEADER):
                raise ValueError("bad header")
            profile = json.loads(raw[len(HEADER):])
        except Exception as e:  # noqa: BLE001 - any malformed hand-off is just dropped
            self.log("handoff_rejected", reason=str(e)[:120])
            writer.close()
            return

        if self.sem.locked():
            self.log("session_refused", ip=profile.get("ip"), reason="max_sessions")
            writer.close()
            return

        async with self.sem:
            # Give the client a moment to send its first bytes so we can pick a responder.
            initial = b""
            try:
                initial = await asyncio.wait_for(reader.read(4096), 1.5)
            except asyncio.TimeoutError:
                pass

            port = int(profile.get("local_port", 0))
            responder = (self.term if port in self.terminal_ports or
                         (initial and not initial.startswith(HTTP_METHODS))
                         else self.http)

            s = Session(reader, writer, profile, initial, self.limits)
            s.bytes_in = len(initial)
            sid = f"{profile.get('conn', 0)}-{int(time.time())}"
            self.log("session_start", sid=sid, ip=profile.get("ip"), port=port, responder=responder.name,
                     mean=profile.get("mean"), variance=profile.get("variance"), deltas=profile.get("deltas"))
            reason = "completed"
            try:
                await asyncio.wait_for(responder.run(s), self.limits.max_duration_s + 5)
                if s.expired():
                    reason = "limit_reached"
            except asyncio.TimeoutError:
                reason = "max_duration"
            except (ConnectionError, OSError):
                reason = "client_disconnected"
            finally:
                try:
                    writer.close()
                    await writer.wait_closed()
                except Exception:  # noqa: BLE001
                    pass
                self.log("session_end", sid=sid, ip=profile.get("ip"), responder=responder.name, reason=reason,
                         duration_s=round(time.monotonic() - s.started, 2), bytes_out=s.bytes_out,
                         bytes_in=s.bytes_in, commands=s.commands[-20:])


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9900)
    ap.add_argument("--log", default="sessions.jsonl")
    ap.add_argument("--max-sessions", type=int, default=256)
    ap.add_argument("--max-duration", type=float, default=900.0, help="seconds per tarpit session")
    ap.add_argument("--max-bytes", type=int, default=4 * 1024 * 1024, help="output cap per session")
    ap.add_argument("--terminal-ports", type=int, nargs="*", default=[2222, 2323],
                    help="listener ports that always get the terminal simulator")
    args = ap.parse_args()

    orch = Orchestrator(args)
    server = await asyncio.start_server(orch.handle, args.host, args.port, limit=16 * 1024)
    orch.log("orchestrator_listen", host=args.host, port=args.port)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
