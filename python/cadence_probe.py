"""Local test client: imitates a fixed-cadence scraper against your own listener.

Sends HTTP GETs on new connections every --interval seconds (+/- --jitter) and
reports how each one was answered. After ~6 requests at a steady 2.5 s cadence
the listener should flag the host and later requests stall in the tarpit.

Only targets loopback addresses.

    python cadence_probe.py --port 8080 --interval 2.5 --count 10
"""

from __future__ import annotations

import argparse
import random
import socket
import time


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1", choices=["127.0.0.1", "localhost"])
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--interval", type=float, default=2.5)
    ap.add_argument("--jitter", type=float, default=0.1)
    ap.add_argument("--count", type=int, default=10)
    ap.add_argument("--read-seconds", type=float, default=6.0, help="how long to read each reply")
    args = ap.parse_args()

    for i in range(1, args.count + 1):
        t0 = time.monotonic()
        with socket.create_connection((args.host, args.port), timeout=args.read_seconds) as s:
            s.sendall(f"GET /page/{i} HTTP/1.1\r\nHost: {args.host}\r\nUser-Agent: cadence-probe\r\n\r\n".encode())
            got = b""
            deadline = t0 + args.read_seconds
            while time.monotonic() < deadline:
                s.settimeout(max(0.05, deadline - time.monotonic()))
                try:
                    chunk = s.recv(4096)
                except socket.timeout:
                    break
                if not chunk:
                    break
                got += chunk
                if b"Content-Length" in got and b"</html>" in got:   # benign page fully received
                    break
        elapsed = time.monotonic() - t0
        status = got.split(b"\r\n", 1)[0].decode(errors="replace") or "(nothing yet)"
        print(f"#{i:<3} {elapsed:5.2f}s  {len(got):6d} bytes  {status[:70]!r}")
        # Sleep so the *gap between requests* matches the interval.
        time.sleep(max(0.0, args.interval + random.uniform(-args.jitter, args.jitter) - (time.monotonic() - t0)))


if __name__ == "__main__":
    main()
