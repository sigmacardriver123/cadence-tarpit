# Sentinel v1

Sentinel watches the TCP traffic that reaches your development machine, spots clients that send requests at a steady, machine-like pace, and slows them down. Caught clients get very slow fake responses (an endless HTTP 500 error stream or a fake shell) instead of your real content. A local web dashboard shows what's happening live.

It's for your own machine only. It doesn't change firewall rules, system settings or other processes, and its fake responses are generated text: nothing a client sends is ever executed.

```
 client ──► sentinel.exe  (C++, listens on 8080 / 8081 / 2222)
              │  per IP: time of last packet, last 5 pauses, bytes received
              │  steady pace (mean 1.5–4.5 s, variance < 0.25)  →  TARPIT
              │
              ├─ normal client → small "Development server" page
              └─ caught client → relayed to ─► orchestrator.py (127.0.0.1:9900)
                                                ├─ slow HTTP 500 stack-trace stream
                                                └─ fake terminal
 telemetry.jsonl + sessions.jsonl ──► dashboard.py ──► http://127.0.0.1:9901/
```

---

## 1. Requirements

| What | Version | Notes |
|---|---|---|
| Windows | 10 or 11 | The listener uses Winsock, so it's Windows-only. |
| Visual Studio Build Tools | 2019 or later | Install the **Desktop development with C++** workload. Only needed to build `sentinel.exe`. |
| Python | 3.9 or later | Standard library only, so there's nothing to `pip install`. Tested on 3.15. |

To check Python:

```powershell
python --version
```

If you don't have the C++ tools, download **Build Tools for Visual Studio** from Microsoft. In the installer, tick **Desktop development with C++**, then finish the install.

## 2. Build the listener

Open PowerShell in this folder (`sentinel-v1`). **Run every command in this README from this folder.**

> PowerShell only runs a script by relative path if it starts with `.\`. Typing `cpp\build.bat` without it gives *"The module 'cpp' could not be loaded"*.

```powershell
.\cpp\build.bat
```

`build.bat` finds Visual Studio by itself, so you don't need a special Developer prompt. A line saying `'vswhere.exe' is not recognized` comes from Microsoft's own setup script and is harmless. The build succeeded when it ends with `main.cpp` and no errors, and `cpp\sentinel.exe` exists.

Check the timing maths:

```powershell
.\cpp\sentinel.exe --self-test
```

You should see 7 `PASS` lines and `self-test passed`.

**With CMake instead:**

```powershell
cmake -S cpp -B build
```

```powershell
cmake --build build --config Release
```

The executable is then `build\Release\sentinel.exe`, so use that path in the steps below.

## 3. Start it

Sentinel has three parts. Start each one in its own PowerShell window, all from this folder, **in this order**.

**Window 1: orchestrator** (serves the fake responses):

```powershell
python .\python\orchestrator.py --log sessions.jsonl
```

Ready when it prints `"event":"orchestrator_listen"`.

**Window 2: listener:**

```powershell
.\cpp\sentinel.exe --ports 8080,8081,2222 --log telemetry.jsonl
```

Ready when it prints one `"event":"listen"` line per port.

**Window 3: dashboard:**

```powershell
python .\python\dashboard.py --telemetry telemetry.jsonl --sessions sessions.jsonl
```

Then open **http://127.0.0.1:9901/** in your browser. The status badge in the top-left should say **live**.

To stop any part, press **Ctrl+C** in its window.

## 4. Check that it works

In a fourth window, run the test client. It behaves like a scraper that sends one request every 2.5 seconds:

```powershell
python .\python\cadence_probe.py --port 8080 --interval 2.5 --count 10
```

Expected output:

```
#1    0.02s     226 bytes  'HTTP/1.1 200 OK'
...
#5    0.02s     226 bytes  'HTTP/1.1 200 OK'
#6    6.01s      56 bytes  'HTTP/1.1 500 Internal Server Error'
...
#10   6.00s      59 bytes  'HTTP/1.1 500 Internal Server Error'
```

Requests 1–5 get the normal page. Request 6 completes the fifth pause, so the host is caught. From then on every request crawls through the slow error stream; the probe gives up after 6 s, but a real scraper can be held for up to 15 minutes per request.

On the dashboard, `127.0.0.1` now shows a **TARPIT** badge, five evenly spaced dots under *Last 5 pauses*, and growing *Scraper time held* and *Deception bytes served* totals.

> **Your own IP gets caught too.** Once `127.0.0.1` is flagged, your browser's visits to `http://127.0.0.1:8080` are tarpitted as well. To clear the flag, restart `sentinel.exe`: flags live in memory only.

## 5. Watching your network, not just this machine

By default the listener only accepts connections from this machine (`127.0.0.1`). To watch scrapers on your network:

1. Start the listener on all interfaces:

   ```powershell
   .\cpp\sentinel.exe --bind 0.0.0.0 --ports 8080,8081,2222 --log telemetry.jsonl
   ```

2. Allow the ports through Windows Firewall. Run this in an **Administrator** PowerShell:

   ```powershell
   New-NetFirewallRule -DisplayName "Sentinel" -Direction Inbound -Protocol TCP -LocalPort 8080,8081,2222 -Action Allow -Profile Private
   ```

   `-Profile Private` keeps the ports closed on public Wi-Fi. To remove the rule later:

   ```powershell
   Remove-NetFirewallRule -DisplayName "Sentinel"
   ```

The orchestrator and dashboard always stay on `127.0.0.1`; they never need opening.

## 6. Options

### `sentinel.exe`

| Flag | Default | Meaning |
|---|---|---|
| `--bind ADDR` | `127.0.0.1` | IPv4 address to listen on |
| `--ports P1,P2,…` | `8080,8081` | Ports to listen on |
| `--orchestrator HOST:PORT` | `127.0.0.1:9900` | Where to send caught clients |
| `--log PATH` | `telemetry.jsonl` | Event log (one JSON object per line) |
| `--max-conns N` | `512` | Maximum simultaneous connections |
| `--self-test` | | Run the timing checks and exit |

### `orchestrator.py`

| Flag | Default | Meaning |
|---|---|---|
| `--host` / `--port` | `127.0.0.1` / `9900` | Where to listen for hand-offs |
| `--log PATH` | `sessions.jsonl` | Session log |
| `--max-sessions N` | `256` | Maximum simultaneous tarpit sessions |
| `--max-duration S` | `900` | Seconds to hold one caught connection |
| `--max-bytes N` | `4194304` | Output cap per session (4 MB) |
| `--terminal-ports P …` | `2222 2323` | Listener ports that always get the fake terminal instead of the HTTP 500 stream |

### `dashboard.py`

| Flag | Default | Meaning |
|---|---|---|
| `--telemetry PATH` | `telemetry.jsonl` | Listener log to read |
| `--sessions PATH` | `sessions.jsonl` | Orchestrator log to read |
| `--port N` | `9901` | Dashboard port (always on `127.0.0.1`) |

### `cadence_probe.py`

| Flag | Default | Meaning |
|---|---|---|
| `--port N` | `8080` | Listener port to hit (loopback only) |
| `--interval S` | `2.5` | Seconds between requests |
| `--jitter S` | `0.1` | Random variation per request |
| `--count N` | `10` | Number of requests |
| `--read-seconds S` | `6` | How long to wait for each reply |

## 7. How detection works

- A **pause** is the gap between two reads from the same IP that's at least 0.25 s. Reads closer together count as one request split across network packets, so they don't distort the timing.
- The listener keeps each IP's **last 5 pauses**. Once it has 5, it computes their mean and variance. A mean between **1.5 and 4.5 s** with variance **below 0.25** means the client is "automated", and the IP is flagged.
- Flags are **sticky**: a flagged IP stays in the tarpit until it has been idle for 30 minutes, even if being slowed down changes its timing. That's why the dashboard can show *organic* (its current timing) next to **TARPIT**.
- New connections from a flagged IP go straight to the orchestrator. HTTP clients get the slow error stream; anything else, or anything on a `--terminal-ports` port, gets the fake terminal.

Tunables (the band, variance threshold and window size) are constants at the top of `cpp/telemetry.hpp`. Rebuild after changing them.

## 8. Logs

Both logs are JSON Lines files written to the folder you start each program from.

- **`telemetry.jsonl`** (listener): `listen`, `connect`, `cadence` (mean, variance, pauses, class), `tarpit_enter`, `handoff`, `tarpit_active`, `close`, `evict`, `error`, `shutdown`.
- **`sessions.jsonl`** (orchestrator): `session_start`, `session_end` (duration, bytes sent, end reason, last 20 commands typed into the fake terminal).

The logs grow without limit. Delete or move them while Sentinel is stopped.

## 9. Troubleshooting

| Symptom | Fix |
|---|---|
| `The module 'cpp' could not be loaded` | Add `.\` in front: `.\cpp\build.bat`. |
| `MSVC C++ build tools not found` | Install Build Tools with the **Desktop development with C++** workload. |
| `bind/listen :8080` error at startup | Another program uses that port. Pick others, e.g. `--ports 18080,18081`. To see what's using it: `Get-NetTCPConnection -LocalPort 8080 -State Listen` |
| Caught clients are disconnected straight away, log shows `orchestrator unreachable` | Start `orchestrator.py` first, and check `--orchestrator` matches its `--port`. |
| Dashboard says **dashboard offline** | `dashboard.py` isn't running, or you opened the wrong port. |
| Dashboard stays empty | Run `dashboard.py` from the same folder as the other two, or pass the full log paths. |
| Your own browser gets a slow 500 page | Your IP was flagged. Restart `sentinel.exe` to clear it. |

## 10. Files

| Path | What it does |
|---|---|
| `cpp/telemetry.hpp` | Per-IP record, variance calculation, classification, tunables |
| `cpp/main.cpp` | Multi-port listener, hand-off and relay, event log, `--self-test` |
| `cpp/build.bat` | One-step MSVC build |
| `cpp/CMakeLists.txt` | CMake build |
| `python/orchestrator.py` | Accepts hand-offs, picks a responder, enforces limits |
| `python/responders.py` | Fake terminal and HTTP 500 stream |
| `python/dashboard.py` | Dashboard server: reads both logs, serves the page and `/api/state` |
| `python/dashboard.html` | Dashboard page |
| `python/cadence_probe.py` | Test client that acts like a scraper |

## 11. Limits in v1

- IPv4 only.
- If the orchestrator is down, caught connections are closed instead of held.
- Everyone behind one router or proxy shares a single IP, so they're judged together.
- Flags are in memory only, so restarting the listener forgets them.
- Built-in caps: 512 connections, 16 KB per buffered request, 64 KB relay buffer each way, 1 hour per tarpit connection, 100,000 tracked IPs, 256 tarpit sessions, 15 minutes and 4 MB per session.
