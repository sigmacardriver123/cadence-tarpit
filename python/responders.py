"""Deception responders for Sentinel's tarpit.

Both responders only produce synthetic text. Nothing here executes commands,
reads real files, or touches the host: the "terminal" is a lookup table over an
in-memory fake filesystem, and the HTTP 500 stream is generated from templates.
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone


# --------------------------------------------------------------------------
# Session plumbing shared by responders
# --------------------------------------------------------------------------
@dataclass
class Limits:
    max_duration_s: float = 900.0      # hard cap per tarpit session
    max_bytes_out: int = 4 * 1024 * 1024
    idle_timeout_s: float = 120.0      # terminal: give up if the client stops typing
    max_line: int = 1024


@dataclass
class Session:
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    profile: dict
    initial: bytes
    limits: Limits
    started: float = field(default_factory=time.monotonic)
    bytes_out: int = 0
    bytes_in: int = 0
    commands: list[str] = field(default_factory=list)
    rng: random.Random = field(default_factory=random.Random)

    def expired(self) -> bool:
        return (time.monotonic() - self.started > self.limits.max_duration_s
                or self.bytes_out >= self.limits.max_bytes_out)

    async def send(self, data: bytes) -> None:
        self.writer.write(data)
        self.bytes_out += len(data)
        await self.writer.drain()

    async def drip(self, text: str, cps: tuple[float, float] = (40, 120)) -> None:
        """Write text in small pieces at a human-ish characters-per-second rate."""
        data = text.encode("utf-8", "replace")
        i = 0
        while i < len(data) and not self.expired():
            n = self.rng.randint(1, 8)
            await self.send(data[i:i + n])
            i += n
            await asyncio.sleep(n / self.rng.uniform(*cps))


# --------------------------------------------------------------------------
# A) Interactive terminal simulator
# --------------------------------------------------------------------------
def _fake_log(rng: random.Random, lines: int = 60) -> str:
    services = ["scheduler", "ingest", "auth-proxy", "report-builder", "cache-warmer"]
    msgs = [
        "job batch completed rows={n} elapsed_ms={ms}",
        "cache miss ratio={r:.2f} window=60s",
        "healthcheck ok upstream=127.0.0.1:{port}",
        "retrying request attempt={a}/5 backoff_ms={ms}",
        "rotated log segment seq={n}",
        "config reload requested by local admin socket",
        "WARN slow query duration_ms={ms} table=report_rows",
    ]
    t = datetime.now(timezone.utc) - timedelta(hours=6)
    out = []
    for _ in range(lines):
        t += timedelta(seconds=rng.randint(5, 400))
        m = rng.choice(msgs).format(n=rng.randint(10, 99999), ms=rng.randint(3, 9000),
                                    r=rng.random(), port=rng.randint(3000, 9000), a=rng.randint(1, 5))
        out.append(f"{t:%Y-%m-%d %H:%M:%S} [{rng.choice(services)}] {m}")
    return "\n".join(out) + "\n"


FAKE_CONFIG = """\
; application settings (development sandbox)
[server]
host = 0.0.0.0
port = 8080
workers = 4

[database]
driver = postgres
host = db.example.invalid
name = devdb
user = app_readonly
password = CHANGEME-placeholder

[features]
reports_v2 = true
legacy_export = false
"""

FAKE_README = "Internal sandbox. Data is synthetic. See docs/ for runbooks.\n"


class TerminalSimulator:
    name = "terminal"

    def __init__(self, hostname: str = "devbox-07", user: str = "svc_app"):
        self.hostname = hostname
        self.user = user

    def _fs(self, rng: random.Random) -> dict[str, str | None]:
        # Path -> content (None marks a directory).
        return {
            "/": None, "/home": None, f"/home/{self.user}": None,
            f"/home/{self.user}/README.txt": FAKE_README,
            "/etc": None, "/etc/app": None, "/etc/app/config.ini": FAKE_CONFIG,
            "/var": None, "/var/log": None, "/var/log/app": None,
            "/var/log/app/service.log": _fake_log(rng),
            "/var/log/app/service.log.1": _fake_log(rng, 120),
            "/srv": None, "/srv/app": None,
            "/srv/app/VERSION": "4.12.3-build.881\n",
        }

    async def run(self, s: Session) -> None:
        fs = self._fs(s.rng)
        cwd = f"/home/{self.user}"
        await s.drip(f"\r\nWelcome to {self.hostname} (GNU/Linux 5.15.0 x86_64)\r\n\r\n"
                     f"Last login: {datetime.now():%a %b %d %H:%M:%S %Y} from 10.0.3.14\r\n")

        pending = s.initial.decode("utf-8", "replace")
        while not s.expired():
            await s.drip(f"{self.user}@{self.hostname}:{cwd}$ ", cps=(200, 400))

            # Take a line from bytes already received, or wait for one.
            if "\n" not in pending:
                try:
                    chunk = await asyncio.wait_for(s.reader.readline(), s.limits.idle_timeout_s)
                except (asyncio.TimeoutError, asyncio.LimitOverrunError, ValueError):
                    return
                if not chunk:
                    return
                s.bytes_in += len(chunk)
                pending += chunk.decode("utf-8", "replace")
            line, _, pending = pending.partition("\n")
            line = "".join(ch for ch in line[: s.limits.max_line] if ch.isprintable()).strip()
            if not line:
                continue
            s.commands.append(line[:200])

            await asyncio.sleep(s.rng.uniform(1.5, 4.0))   # artificial "processing" delay
            reply, cwd, done = self._respond(line, cwd, fs, s.rng)
            if reply:
                await s.drip(reply.replace("\n", "\r\n"))
            if done:
                return

    def _resolve(self, cwd: str, arg: str) -> str:
        path = arg if arg.startswith("/") else f"{cwd.rstrip('/')}/{arg}"
        parts: list[str] = []
        for p in path.split("/"):
            if p in ("", "."):
                continue
            if p == "..":
                if parts:
                    parts.pop()
            else:
                parts.append(p)
        return "/" + "/".join(parts)

    def _respond(self, line: str, cwd: str, fs: dict, rng: random.Random) -> tuple[str, str, bool]:
        argv = line.split()
        cmd, args = argv[0], argv[1:]
        if cmd in ("exit", "logout", "quit"):
            return "logout\n", cwd, True
        if cmd == "help":
            return "available: ls cd pwd cat tail whoami id uname ps df exit\n", cwd, False
        if cmd == "pwd":
            return cwd + "\n", cwd, False
        if cmd == "whoami":
            return self.user + "\n", cwd, False
        if cmd == "id":
            return f"uid=1001({self.user}) gid=1001({self.user}) groups=1001({self.user}),998(app)\n", cwd, False
        if cmd == "uname":
            return f"Linux {self.hostname} 5.15.0-91-generic #101-Ubuntu SMP x86_64 GNU/Linux\n", cwd, False
        if cmd == "df":
            return ("Filesystem     1K-blocks     Used Available Use% Mounted on\n"
                    "/dev/sda1       98831908 61244104  32538320  66% /\n"), cwd, False
        if cmd == "ps":
            rows = ["  PID TTY          TIME CMD", " 1123 ?        00:41:07 app-server",
                    " 1187 ?        00:03:12 scheduler", " 2290 pts/0    00:00:00 bash"]
            return "\n".join(rows) + "\n", cwd, False
        if cmd == "cd":
            target = self._resolve(cwd, args[0] if args else f"/home/{self.user}")
            if fs.get(target, "missing") is None:
                return "", target, False
            return f"bash: cd: {args[0] if args else ''}: No such file or directory\n", cwd, False
        if cmd == "ls":
            target = self._resolve(cwd, next((a for a in args if not a.startswith("-")), "."))
            if target not in fs:
                return f"ls: cannot access '{target}': No such file or directory\n", cwd, False
            if fs[target] is not None:
                return target.rsplit("/", 1)[-1] + "\n", cwd, False
            prefix = target.rstrip("/") + "/"
            kids = sorted({p[len(prefix):].split("/")[0] for p in fs if p.startswith(prefix) and p != target})
            return "  ".join(kids) + ("\n" if kids else ""), cwd, False
        if cmd in ("cat", "tail", "head", "less", "more"):
            files = [a for a in args if not a.startswith("-") and not a.isdigit()]
            if not files:
                return "", cwd, False
            target = self._resolve(cwd, files[0])
            content = fs.get(target, "missing")
            if content == "missing":
                return f"{cmd}: {files[0]}: No such file or directory\n", cwd, False
            if content is None:
                return f"{cmd}: {files[0]}: Is a directory\n", cwd, False
            if cmd == "tail":
                content = "\n".join(content.splitlines()[-10:]) + "\n"
            elif cmd == "head":
                content = "\n".join(content.splitlines()[:10]) + "\n"
            return content, cwd, False
        return f"bash: {cmd}: command not found\n", cwd, False


# --------------------------------------------------------------------------
# B) HTTP 500 stack-trace streamer
# --------------------------------------------------------------------------
_JAVA_PKGS = ["com.example.platform.billing", "com.example.platform.reports", "com.example.core.data",
              "com.example.core.http", "com.example.integration.queue"]
_JAVA_CLASSES = ["InvoiceService", "ReportAssembler", "RowMapper", "RequestDispatcher", "RetryTemplate",
                 "ConnectionPool", "SessionResolver", "ExportPipeline", "TenantContext", "AuditInterceptor"]
_JAVA_METHODS = ["handle", "process", "resolve", "invoke", "apply", "execute", "mapRow", "doFilter", "lambda$run$0"]
_EXCEPTIONS = [
    ("java.lang.IllegalStateException", "Report context not initialized for tenant"),
    ("java.util.concurrent.TimeoutException", "Upstream did not respond within 30000 ms"),
    ("com.example.core.data.DataAccessException", "Could not obtain connection from pool (active=64, idle=0)"),
    ("java.lang.NullPointerException", "Cannot invoke \"Row.getColumn()\" because \"row\" is null"),
    ("com.example.core.http.UpstreamException", "502 from internal service report-builder"),
]
_PY_MODULES = ["/srv/app/handlers/export.py", "/srv/app/core/db.py", "/srv/app/core/retry.py",
               "/usr/lib/python3/site-packages/framework/routing.py"]


class Http500Streamer:
    name = "http500"

    async def run(self, s: Session) -> None:
        drain = asyncio.create_task(self._drain_input(s))
        try:
            rid = uuid.UUID(int=s.rng.getrandbits(128))
            head = ("HTTP/1.1 500 Internal Server Error\r\n"
                    "Content-Type: text/plain; charset=utf-8\r\n"
                    "Transfer-Encoding: chunked\r\n"
                    f"X-Request-Id: {rid}\r\n"
                    "Cache-Control: no-store\r\n"
                    "Connection: keep-alive\r\n\r\n")
            # Status line and headers trickle out slowly so the client stays waiting.
            await s.drip(head, cps=(6, 14))
            if s.expired():          # cap hit mid-header: just stop, no body framing
                return

            while not s.expired():
                block = self._error_block(s.rng)
                for line in block:
                    if s.expired():
                        break
                    data = (line + "\n").encode()
                    await s.send(f"{len(data):x}\r\n".encode() + data + b"\r\n")
                    await asyncio.sleep(s.rng.uniform(0.3, 1.5))
            await s.send(b"0\r\n\r\n")      # well-formed end of chunked body
        finally:
            drain.cancel()

    async def _drain_input(self, s: Session) -> None:
        # Read and discard whatever the client sends so its writes never block.
        try:
            while True:
                chunk = await s.reader.read(4096)
                if not chunk:
                    return
                s.bytes_in += len(chunk)
        except (asyncio.CancelledError, ConnectionError):
            return

    def _error_block(self, rng: random.Random) -> list[str]:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")[:-4] + "Z"
        exc, msg = rng.choice(_EXCEPTIONS)
        lines = [f"{ts} ERROR [req-{rng.getrandbits(32):08x}] Unhandled exception while processing request",
                 f"{exc}: {msg}"]
        for _ in range(rng.randint(12, 35)):
            cls = rng.choice(_JAVA_CLASSES)
            lines.append(f"\tat {rng.choice(_JAVA_PKGS)}.{cls}.{rng.choice(_JAVA_METHODS)}"
                         f"({cls}.java:{rng.randint(20, 1400)})")
        cause, cmsg = rng.choice(_EXCEPTIONS)
        lines.append(f"Caused by: {cause}: {cmsg}")
        lines += [f"\tat {rng.choice(_JAVA_PKGS)}.{rng.choice(_JAVA_CLASSES)}.{rng.choice(_JAVA_METHODS)}"
                  f"(Native Method)" for _ in range(rng.randint(3, 8))]
        lines.append(f"\t... {rng.randint(10, 80)} more")
        if rng.random() < 0.4:
            lines.append("Traceback (most recent call last):")
            for _ in range(rng.randint(3, 7)):
                lines.append(f'  File "{rng.choice(_PY_MODULES)}", line {rng.randint(10, 600)}, in '
                             f'{rng.choice(["dispatch", "fetch_rows", "with_retry", "render"])}')
            lines.append("RuntimeError: worker pool exhausted; request queued for retry")
        lines.append("")
        return lines
