// main.cpp - Sentinel Phase 1: multi-port telemetry listener with tarpit hand-off.
//
// Single-threaded event loop over non-blocking Winsock sockets driven by WSAPoll.
//
//   OBSERVING   client bytes are timed per source IP; HTTP-looking requests get
//               a small benign 200 page so normal tools keep working.
//   CONNECTING  host was classified as automated: a non-blocking connect to the
//               local Python orchestrator is in flight.
//   PROXYING    (TARPIT_MODE) bytes are relayed client <-> orchestrator, which
//               serves slow deception content. Telemetry keeps recording.
//
// The process only accepts, reads, and writes on its own sockets. It does not
// touch firewall rules, other processes, or the system configuration.

#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "telemetry.hpp"

#ifdef _MSC_VER
#pragma comment(lib, "Ws2_32.lib")
#endif

using namespace sentinel;

namespace {

// ===========================================================================
// Configuration
// ===========================================================================
struct Config {
    std::string           bind_addr = "127.0.0.1";
    std::vector<uint16_t> ports{8080, 8081};
    std::string           orch_addr = "127.0.0.1";
    uint16_t              orch_port = 9900;
    std::string           log_path  = "telemetry.jsonl";
    std::size_t           max_conns          = 512;
    std::size_t           max_request_bytes  = 16 * 1024;
    std::size_t           relay_buffer_limit = 64 * 1024;
    double                observe_idle_sec   = 30.0;
    double                proxy_max_sec      = 3600.0;   // hard safety cap per tarpit connection
    double                profile_ttl_sec    = 1800.0;   // evict idle IP profiles after this
    std::size_t           max_profiles       = 100000;
};

// ===========================================================================
// Logging (JSON lines to stdout + file)
// ===========================================================================
std::string json_escape(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 8);
    for (unsigned char c : s) {
        switch (c) {
            case '"':  out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n";  break;
            case '\r': out += "\\r";  break;
            case '\t': out += "\\t";  break;
            default:
                if (c < 0x20) { char b[8]; std::snprintf(b, sizeof b, "\\u%04x", c); out += b; }
                else out += static_cast<char>(c);
        }
    }
    return out;
}

std::string deltas_json(const std::vector<double>& d) {
    std::ostringstream o;
    o.setf(std::ios::fixed); o.precision(3);
    o << '[';
    for (std::size_t i = 0; i < d.size(); ++i) o << (i ? "," : "") << d[i];
    o << ']';
    return o.str();
}

std::string iso_now() {
    SYSTEMTIME st; GetSystemTime(&st);
    char b[40];
    std::snprintf(b, sizeof b, "%04u-%02u-%02uT%02u:%02u:%02u.%03uZ",
                  st.wYear, st.wMonth, st.wDay, st.wHour, st.wMinute, st.wSecond, st.wMilliseconds);
    return b;
}

class EventLog {
public:
    explicit EventLog(const std::string& path) : file_(path, std::ios::app) {}
    // `fields` is a pre-built JSON fragment: "\"k\":v,..." (may be empty)
    void emit(const char* event, const std::string& fields) {
        std::string line = "{\"ts\":\"" + iso_now() + "\",\"event\":\"" + event + "\"";
        if (!fields.empty()) line += "," + fields;
        line += "}\n";
        std::fwrite(line.data(), 1, line.size(), stdout);
        std::fflush(stdout);
        if (file_) { file_ << line; file_.flush(); }
    }
private:
    std::ofstream file_;
};

// ===========================================================================
// Connection state
// ===========================================================================
enum class Mode { Observing, Connecting, Proxying };

const char* mode_name(Mode m) {
    switch (m) {
        case Mode::Observing:  return "observing";
        case Mode::Connecting: return "connecting";
        case Mode::Proxying:   return "tarpit";
    }
    return "?";
}

struct Connection {
    uint64_t    id = 0;
    SOCKET      client   = INVALID_SOCKET;
    SOCKET      upstream = INVALID_SOCKET;
    std::string ip;
    uint16_t    remote_port = 0;
    uint16_t    local_port  = 0;
    Mode        mode = Mode::Observing;

    std::string inbound;      // client bytes held while observing
    std::string to_client;    // pending writes to the client
    std::string to_upstream;  // pending writes to the orchestrator

    bool close_after_flush = false;
    Clock::time_point opened{};
    Clock::time_point last_activity{};
    uint64_t bytes_in = 0, bytes_out = 0;
};

std::atomic<bool> g_running{true};
BOOL WINAPI on_console_ctrl(DWORD) { g_running = false; return TRUE; }

bool set_nonblocking(SOCKET s) {
    u_long on = 1;
    return ioctlsocket(s, FIONBIO, &on) == 0;
}

double seconds_since(Clock::time_point t, Clock::time_point now) {
    return std::chrono::duration<double>(now - t).count();
}

const std::string kBenignBody =
    "<!doctype html><html><head><title>dev</title></head>"
    "<body><p>Development server.</p></body></html>";

std::string benign_response() {
    return "HTTP/1.1 200 OK\r\n"
           "Content-Type: text/html; charset=utf-8\r\n"
           "Content-Length: " + std::to_string(kBenignBody.size()) + "\r\n"
           "Connection: keep-alive\r\n"
           "Cache-Control: no-store\r\n\r\n" + kBenignBody;
}

// ===========================================================================
// Server
// ===========================================================================
class Server {
public:
    Server(Config cfg) : cfg_(std::move(cfg)), log_(cfg_.log_path) {}

    ~Server() {
        for (auto& [id, c] : conns_) close_sockets(*c);
        for (auto& l : listeners_) closesocket(l.sock);
    }

    bool open_listeners() {
        for (uint16_t port : cfg_.ports) {
            SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
            if (s == INVALID_SOCKET) { report_wsa("socket"); return false; }

            BOOL excl = TRUE;  // refuse to share the port with another process
            setsockopt(s, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, reinterpret_cast<const char*>(&excl), sizeof excl);

            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port   = htons(port);
            if (inet_pton(AF_INET, cfg_.bind_addr.c_str(), &addr.sin_addr) != 1) {
                std::cerr << "invalid bind address: " << cfg_.bind_addr << "\n";
                closesocket(s); return false;
            }
            if (bind(s, reinterpret_cast<sockaddr*>(&addr), sizeof addr) == SOCKET_ERROR ||
                listen(s, SOMAXCONN) == SOCKET_ERROR || !set_nonblocking(s)) {
                report_wsa(("bind/listen :" + std::to_string(port)).c_str());
                closesocket(s); return false;
            }
            listeners_.push_back({s, port});
            log_.emit("listen", "\"addr\":\"" + cfg_.bind_addr + "\",\"port\":" + std::to_string(port));
        }
        return true;
    }

    void run() {
        auto last_sweep = Clock::now();
        std::vector<WSAPOLLFD> fds;
        struct Slot { uint64_t conn_id; bool upstream; std::size_t listener; };
        std::vector<Slot> slots;

        while (g_running) {
            fds.clear(); slots.clear();

            for (std::size_t i = 0; i < listeners_.size(); ++i) {
                fds.push_back({listeners_[i].sock, POLLRDNORM, 0});
                slots.push_back({0, false, i});
            }
            for (auto& [id, cp] : conns_) {
                Connection& c = *cp;
                SHORT ce = 0;
                if (!c.close_after_flush) {
                    if (c.mode == Mode::Observing) ce |= POLLRDNORM;
                    else if (c.mode == Mode::Proxying && c.to_upstream.size() < cfg_.relay_buffer_limit) ce |= POLLRDNORM;
                }
                if (!c.to_client.empty()) ce |= POLLWRNORM;
                if (ce) { fds.push_back({c.client, ce, 0}); slots.push_back({id, false, SIZE_MAX}); }

                if (c.upstream != INVALID_SOCKET) {
                    SHORT ue = 0;
                    if (c.mode == Mode::Connecting) ue = POLLWRNORM;
                    else if (c.mode == Mode::Proxying) {
                        if (!c.close_after_flush && c.to_client.size() < cfg_.relay_buffer_limit) ue |= POLLRDNORM;
                        if (!c.to_upstream.empty()) ue |= POLLWRNORM;
                    }
                    if (ue) { fds.push_back({c.upstream, ue, 0}); slots.push_back({id, true, SIZE_MAX}); }
                }
            }

            const int rc = WSAPoll(fds.data(), static_cast<ULONG>(fds.size()), 250);
            if (rc == SOCKET_ERROR) { report_wsa("WSAPoll"); break; }

            const auto now = Clock::now();
            std::vector<uint64_t> to_close;

            for (std::size_t i = 0; rc > 0 && i < fds.size(); ++i) {
                const SHORT rev = fds[i].revents;
                if (!rev) continue;
                const Slot& sl = slots[i];
                if (sl.listener != SIZE_MAX) { accept_all(listeners_[sl.listener], now); continue; }

                auto it = conns_.find(sl.conn_id);
                if (it == conns_.end()) continue;
                Connection& c = *it->second;
                bool ok = sl.upstream ? on_upstream_event(c, rev, now) : on_client_event(c, rev, now);
                if (!ok) to_close.push_back(c.id);
            }

            // Flush-then-close and timeouts.
            for (auto& [id, cp] : conns_) {
                Connection& c = *cp;
                if (c.close_after_flush && c.to_client.empty()) { to_close.push_back(id); continue; }
                const double idle = seconds_since(c.last_activity, now);
                const double age  = seconds_since(c.opened, now);
                if (c.mode == Mode::Observing  && idle > cfg_.observe_idle_sec) { to_close.push_back(id); continue; }
                if (c.mode == Mode::Connecting && idle > 5.0)                  { to_close.push_back(id); continue; }
                if (c.mode == Mode::Proxying   && age  > cfg_.proxy_max_sec)   { to_close.push_back(id); continue; }
            }

            std::sort(to_close.begin(), to_close.end());
            to_close.erase(std::unique(to_close.begin(), to_close.end()), to_close.end());
            for (uint64_t id : to_close) close_connection(id, now);

            if (seconds_since(last_sweep, now) > 60.0) { sweep_profiles(now); last_sweep = now; }
        }
        log_.emit("shutdown", "\"open_connections\":" + std::to_string(conns_.size()) +
                              ",\"profiles\":" + std::to_string(profiles_.size()));
    }

private:
    struct Listener { SOCKET sock; uint16_t port; };

    Config cfg_;
    EventLog log_;
    std::vector<Listener> listeners_;
    std::unordered_map<uint64_t, std::unique_ptr<Connection>> conns_;
    std::unordered_map<std::string, HostProfile> profiles_;   // keyed by remote IP
    uint64_t next_id_ = 1;

    void report_wsa(const char* what) {
        log_.emit("error", std::string("\"op\":\"") + what + "\",\"wsa\":" + std::to_string(WSAGetLastError()));
    }

    // ---- accept -----------------------------------------------------------
    void accept_all(const Listener& l, Clock::time_point now) {
        for (;;) {
            sockaddr_in peer{}; int plen = sizeof peer;
            SOCKET s = accept(l.sock, reinterpret_cast<sockaddr*>(&peer), &plen);
            if (s == INVALID_SOCKET) {
                if (WSAGetLastError() != WSAEWOULDBLOCK) report_wsa("accept");
                return;
            }
            char ipbuf[INET_ADDRSTRLEN] = {};
            inet_ntop(AF_INET, &peer.sin_addr, ipbuf, sizeof ipbuf);
            const std::string ip = ipbuf;

            if (conns_.size() >= cfg_.max_conns || !set_nonblocking(s)) {
                closesocket(s);
                log_.emit("drop", "\"ip\":\"" + ip + "\",\"reason\":\"capacity\"");
                continue;
            }

            auto c = std::make_unique<Connection>();
            c->id = next_id_++;
            c->client = s;
            c->ip = ip;
            c->remote_port = ntohs(peer.sin_port);
            c->local_port  = l.port;
            c->opened = c->last_activity = now;

            HostProfile& p = profile_for(ip, now);
            ++p.connections; ++p.open_connections; p.last_seen = now;

            log_.emit("connect", "\"conn\":" + std::to_string(c->id) + ",\"ip\":\"" + ip +
                                 "\",\"port\":" + std::to_string(l.port) +
                                 ",\"known_tarpit\":" + (p.tarpit ? "true" : "false"));

            Connection& ref = *c;
            conns_.emplace(c->id, std::move(c));
            if (p.tarpit) begin_handoff(ref, p, now);   // already-flagged hosts go straight in
        }
    }

    HostProfile& profile_for(const std::string& ip, Clock::time_point now) {
        auto it = profiles_.find(ip);
        if (it != profiles_.end()) return it->second;
        if (profiles_.size() >= cfg_.max_profiles) sweep_profiles(now, /*force_oldest=*/true);
        HostProfile& p = profiles_[ip];
        p.first_seen = p.last_seen = now;
        return p;
    }

    // ---- client side ------------------------------------------------------
    bool on_client_event(Connection& c, SHORT rev, Clock::time_point now) {
        if (rev & (POLLERR | POLLNVAL)) return false;

        if (rev & POLLWRNORM) { if (!flush(c.client, c.to_client, c.bytes_out)) return false; }

        if (rev & (POLLRDNORM | POLLHUP)) {
            char buf[4096];
            const int n = recv(c.client, buf, sizeof buf, 0);
            if (n == 0) return false;                                   // client closed
            if (n == SOCKET_ERROR) return WSAGetLastError() == WSAEWOULDBLOCK;

            c.last_activity = now;
            c.bytes_in += static_cast<uint64_t>(n);
            HostProfile& p = profile_for(c.ip, now);
            const bool new_delta = record_packet(p, static_cast<std::size_t>(n), now);
            const bool was_observing = c.mode == Mode::Observing;
            if (was_observing) c.inbound.append(buf, static_cast<std::size_t>(n));

            // Keep reporting cadence after a host is tarpitted so the dashboard stays current.
            // evaluate() only hands off Observing connections, so this is safe in every mode.
            if (new_delta) evaluate(c, p, now);

            if (was_observing) {
                if (c.mode == Mode::Observing) {
                    if (c.inbound.find("\r\n\r\n") != std::string::npos) {   // looks like an HTTP request
                        c.to_client += benign_response();
                        c.inbound.clear();
                    } else if (c.inbound.size() > cfg_.max_request_bytes) {
                        return false;
                    }
                }
            } else {
                // TARPIT / CONNECTING: forward to orchestrator (buffered while connecting).
                c.to_upstream.append(buf, static_cast<std::size_t>(n));
                if (c.to_upstream.size() > cfg_.relay_buffer_limit * 4) return false;
            }
        }
        return true;
    }

    void evaluate(Connection& c, HostProfile& p, Clock::time_point now) {
        const CadenceStats s = analyze_cadence(p.deltas);
        const Behavior b = classify(s);

        std::ostringstream f;
        f.setf(std::ios::fixed); f.precision(4);
        f << "\"ip\":\"" << c.ip << "\",\"samples\":" << s.samples << ",\"mean\":" << s.mean
          << ",\"variance\":" << s.variance << ",\"deltas\":" << deltas_json(p.deltas)
          << ",\"bytes\":" << p.bytes_received << ",\"class\":\"" << to_string(b) << "\"";
        log_.emit("cadence", f.str());

        if (b == Behavior::Automated && !p.tarpit) {
            p.tarpit = true;
            log_.emit("tarpit_enter", f.str());
            // Move every observing connection from this IP into TARPIT_MODE.
            for (auto& [id, cp] : conns_)
                if (cp->ip == c.ip && cp->mode == Mode::Observing) begin_handoff(*cp, p, now);
        }
    }

    // ---- hand-off to orchestrator -----------------------------------------
    void begin_handoff(Connection& c, const HostProfile& p, Clock::time_point now) {
        const CadenceStats s = analyze_cadence(p.deltas);
        std::ostringstream h;
        h.setf(std::ios::fixed); h.precision(4);
        h << "SENTINEL/1 {\"conn\":" << c.id << ",\"ip\":\"" << c.ip << "\",\"remote_port\":" << c.remote_port
          << ",\"local_port\":" << c.local_port << ",\"mean\":" << s.mean << ",\"variance\":" << s.variance
          << ",\"deltas\":" << deltas_json(p.deltas) << ",\"bytes_received\":" << p.bytes_received
          << ",\"connections\":" << p.connections << "}\n";

        c.to_upstream = h.str() + c.inbound;   // header line, then anything already received
        c.inbound.clear();
        c.to_client.clear();                    // drop any unsent benign reply
        c.last_activity = now;

        SOCKET u = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        sockaddr_in a{};
        a.sin_family = AF_INET;
        a.sin_port = htons(cfg_.orch_port);
        inet_pton(AF_INET, cfg_.orch_addr.c_str(), &a.sin_addr);

        if (u == INVALID_SOCKET || !set_nonblocking(u)) {
            if (u != INVALID_SOCKET) closesocket(u);
            report_wsa("orchestrator socket");
            c.close_after_flush = true;
            return;
        }
        c.upstream = u;
        if (connect(u, reinterpret_cast<sockaddr*>(&a), sizeof a) == 0) {
            c.mode = Mode::Proxying;
        } else if (WSAGetLastError() == WSAEWOULDBLOCK) {
            c.mode = Mode::Connecting;
        } else {
            report_wsa("orchestrator connect");
            c.close_after_flush = true;
        }
        log_.emit("handoff", "\"conn\":" + std::to_string(c.id) + ",\"ip\":\"" + c.ip + "\",\"mode\":\"" + mode_name(c.mode) + "\"");
    }

    // ---- orchestrator side ------------------------------------------------
    bool on_upstream_event(Connection& c, SHORT rev, Clock::time_point now) {
        if (c.mode == Mode::Connecting) {
            int err = 0, len = sizeof err;
            getsockopt(c.upstream, SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&err), &len);
            if ((rev & (POLLERR | POLLHUP | POLLNVAL)) || err != 0) {
                log_.emit("error", "\"op\":\"orchestrator unreachable\",\"conn\":" + std::to_string(c.id) +
                                   ",\"wsa\":" + std::to_string(err));
                return false;
            }
            c.mode = Mode::Proxying;
            log_.emit("tarpit_active", "\"conn\":" + std::to_string(c.id) + ",\"ip\":\"" + c.ip + "\"");
        }

        if (rev & (POLLERR | POLLNVAL)) return false;
        if (rev & POLLWRNORM) {
            uint64_t sent = 0;
            if (!flush(c.upstream, c.to_upstream, sent)) return false;
        }
        if (rev & (POLLRDNORM | POLLHUP)) {
            char buf[8192];
            const int n = recv(c.upstream, buf, sizeof buf, 0);
            if (n == 0) { c.close_after_flush = true; return true; }   // orchestrator finished
            if (n == SOCKET_ERROR) return WSAGetLastError() == WSAEWOULDBLOCK;
            c.to_client.append(buf, static_cast<std::size_t>(n));
            c.last_activity = now;
        }
        return true;
    }

    // ---- shared helpers ---------------------------------------------------
    static bool flush(SOCKET s, std::string& buf, uint64_t& counter) {
        while (!buf.empty()) {
            const int chunk = static_cast<int>(std::min<std::size_t>(buf.size(), 64 * 1024));
            const int n = send(s, buf.data(), chunk, 0);
            if (n == SOCKET_ERROR) return WSAGetLastError() == WSAEWOULDBLOCK;
            buf.erase(0, static_cast<std::size_t>(n));
            counter += static_cast<uint64_t>(n);
        }
        return true;
    }

    static void close_sockets(Connection& c) {
        if (c.client != INVALID_SOCKET)   { shutdown(c.client, SD_BOTH); closesocket(c.client); c.client = INVALID_SOCKET; }
        if (c.upstream != INVALID_SOCKET) { closesocket(c.upstream); c.upstream = INVALID_SOCKET; }
    }

    void close_connection(uint64_t id, Clock::time_point now) {
        auto it = conns_.find(id);
        if (it == conns_.end()) return;
        Connection& c = *it->second;
        close_sockets(c);
        auto pit = profiles_.find(c.ip);
        if (pit != profiles_.end() && pit->second.open_connections > 0) --pit->second.open_connections;

        std::ostringstream f;
        f.setf(std::ios::fixed); f.precision(2);
        f << "\"conn\":" << c.id << ",\"ip\":\"" << c.ip << "\",\"mode\":\"" << mode_name(c.mode)
          << "\",\"duration_s\":" << seconds_since(c.opened, now)
          << ",\"bytes_in\":" << c.bytes_in << ",\"bytes_out\":" << c.bytes_out;
        log_.emit("close", f.str());
        conns_.erase(it);
    }

    void sweep_profiles(Clock::time_point now, bool force_oldest = false) {
        std::size_t evicted = 0;
        for (auto it = profiles_.begin(); it != profiles_.end();) {
            const HostProfile& p = it->second;
            if (p.open_connections == 0 && seconds_since(p.last_seen, now) > cfg_.profile_ttl_sec) {
                it = profiles_.erase(it); ++evicted;
            } else ++it;
        }
        if (force_oldest && profiles_.size() >= cfg_.max_profiles) {
            auto oldest = profiles_.end();
            for (auto it = profiles_.begin(); it != profiles_.end(); ++it)
                if (it->second.open_connections == 0 &&
                    (oldest == profiles_.end() || it->second.last_seen < oldest->second.last_seen))
                    oldest = it;
            if (oldest != profiles_.end()) { profiles_.erase(oldest); ++evicted; }
        }
        if (evicted) log_.emit("evict", "\"count\":" + std::to_string(evicted) + ",\"remaining\":" + std::to_string(profiles_.size()));
    }
};

// ===========================================================================
// CLI
// ===========================================================================
void usage() {
    std::cout <<
        "sentinel - host telemetry listener with tarpit hand-off\n\n"
        "  --bind ADDR            IPv4 address to listen on (default 127.0.0.1)\n"
        "  --ports P1,P2,...      ports to listen on (default 8080,8081)\n"
        "  --orchestrator H:P     Python orchestrator (default 127.0.0.1:9900)\n"
        "  --log PATH             JSONL event log (default telemetry.jsonl)\n"
        "  --max-conns N          concurrent connection cap (default 512)\n"
        "  --self-test            run analytics unit checks and exit\n";
}

bool parse_args(int argc, char** argv, Config& cfg, bool& self_test) {
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() -> std::string { return (i + 1 < argc) ? argv[++i] : std::string(); };
        if (a == "--bind") cfg.bind_addr = next();
        else if (a == "--ports") {
            cfg.ports.clear();
            std::stringstream ss(next()); std::string tok;
            while (std::getline(ss, tok, ',')) {
                const int p = std::atoi(tok.c_str());
                if (p <= 0 || p > 65535) { std::cerr << "bad port: " << tok << "\n"; return false; }
                cfg.ports.push_back(static_cast<uint16_t>(p));
            }
        }
        else if (a == "--orchestrator") {
            const std::string v = next();
            const auto colon = v.rfind(':');
            if (colon == std::string::npos) { std::cerr << "expected HOST:PORT\n"; return false; }
            cfg.orch_addr = v.substr(0, colon);
            cfg.orch_port = static_cast<uint16_t>(std::atoi(v.c_str() + colon + 1));
        }
        else if (a == "--log") cfg.log_path = next();
        else if (a == "--max-conns") cfg.max_conns = static_cast<std::size_t>(std::max(1, std::atoi(next().c_str())));
        else if (a == "--self-test") self_test = true;
        else { usage(); return false; }
    }
    return !cfg.ports.empty();
}

int run_self_test() {
    int failures = 0;
    auto check = [&](bool ok, const char* name) {
        std::cout << (ok ? "  PASS  " : "  FAIL  ") << name << "\n";
        if (!ok) ++failures;
    };

    // Variance of {2,4,4,4,5,5,7,9} is 4 (textbook example).
    auto s = analyze_cadence({2, 4, 4, 4, 5, 5, 7, 9});
    check(std::abs(s.mean - 5.0) < 1e-9 && std::abs(s.variance - 4.0) < 1e-9, "population variance");

    check(classify(analyze_cadence({2.5, 2.6, 2.4, 2.5, 2.55})) == Behavior::Automated, "steady 2.5s cadence -> automated");
    check(classify(analyze_cadence({0.8, 6.0, 2.2, 11.0, 3.1})) == Behavior::Organic,  "irregular cadence -> organic");
    check(classify(analyze_cadence({0.5, 0.5, 0.5, 0.5, 0.5})) == Behavior::Organic,   "steady but fast -> outside band");
    check(classify(analyze_cadence({2.5, 2.5, 2.5}))           == Behavior::Insufficient, "fewer than 5 samples");

    HostProfile p;
    auto t = Clock::now();
    record_packet(p, 100, t);
    record_packet(p, 100, t + std::chrono::milliseconds(20));      // same burst
    record_packet(p, 100, t + std::chrono::milliseconds(2520));    // new transaction
    check(p.deltas.size() == 1 && p.bytes_received == 300, "burst coalescing");
    for (int i = 0; i < 10; ++i) record_packet(p, 1, t + std::chrono::seconds(5 + 3 * i));
    check(p.deltas.size() == kDeltaWindow, "rolling window capped at 5");

    std::cout << (failures ? "self-test FAILED\n" : "self-test passed\n");
    return failures ? 1 : 0;
}

}  // namespace

int main(int argc, char** argv) {
    Config cfg;
    bool self_test = false;
    if (!parse_args(argc, argv, cfg, self_test)) return 2;
    if (self_test) return run_self_test();

    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) { std::cerr << "WSAStartup failed\n"; return 1; }
    SetConsoleCtrlHandler(on_console_ctrl, TRUE);

    int code = 0;
    {
        Server server(cfg);
        if (server.open_listeners()) server.run();
        else code = 1;
    }
    WSACleanup();
    return code;
}
