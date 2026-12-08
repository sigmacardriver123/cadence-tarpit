// telemetry.hpp - per-host timing telemetry and cadence classification.
//
// Header-only and platform-neutral (no Winsock here) so the analytics can be
// unit-tested without opening a socket:  sentinel.exe --self-test
#pragma once

#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace sentinel {

using Clock = std::chrono::steady_clock;

// ---- Tunables -------------------------------------------------------------
constexpr std::size_t kDeltaWindow    = 5;     // rolling window of pause intervals
constexpr double      kBurstGapSec    = 0.25;  // recv() events closer than this are one transaction
constexpr double      kBotMeanMinSec  = 1.5;   // automated-cadence band, lower bound
constexpr double      kBotMeanMaxSec  = 4.5;   // automated-cadence band, upper bound
constexpr double      kBotVarianceMax = 0.25;  // seconds^2

// ---- Per-IP record --------------------------------------------------------
struct HostProfile {
    Clock::time_point   last_packet_time{};     // last recv() from this IP (any connection)
    bool                has_packet = false;
    std::vector<double> deltas;                 // last kDeltaWindow pause intervals, seconds
    std::uint64_t       bytes_received = 0;

    // Bookkeeping (not used by the classifier)
    Clock::time_point   first_seen{};
    Clock::time_point   last_seen{};
    std::uint64_t       recv_events  = 0;
    std::uint64_t       transactions = 0;
    std::uint64_t       connections  = 0;
    int                 open_connections = 0;
    bool                tarpit = false;         // sticky until the profile is evicted
};

struct CadenceStats {
    std::size_t samples  = 0;
    double      mean     = 0.0;  // seconds
    double      variance = 0.0;  // population variance, seconds^2
    double      stddev   = 0.0;
};

enum class Behavior { Insufficient, Organic, Automated };

inline const char* to_string(Behavior b) {
    switch (b) {
        case Behavior::Insufficient: return "insufficient";
        case Behavior::Organic:      return "organic";
        case Behavior::Automated:    return "automated";
    }
    return "?";
}

// Inter-arrival variance via Welford's online algorithm (numerically stable).
inline CadenceStats analyze_cadence(const std::vector<double>& deltas) {
    CadenceStats s;
    s.samples = deltas.size();
    if (deltas.empty()) return s;

    double mean = 0.0, m2 = 0.0;
    std::size_t n = 0;
    for (double x : deltas) {
        ++n;
        const double d = x - mean;
        mean += d / static_cast<double>(n);
        m2   += d * (x - mean);
    }
    s.mean     = mean;
    s.variance = m2 / static_cast<double>(n);
    s.stddev   = std::sqrt(s.variance);
    return s;
}

inline Behavior classify(const CadenceStats& s) {
    if (s.samples < kDeltaWindow) return Behavior::Insufficient;
    const bool in_band   = s.mean >= kBotMeanMinSec && s.mean <= kBotMeanMaxSec;
    const bool too_regular = s.variance < kBotVarianceMax;
    return (in_band && too_regular) ? Behavior::Automated : Behavior::Organic;
}

// Record one recv() event. A "transaction" starts when the gap since the
// previous recv() from this IP is at least kBurstGapSec; that gap is the pause
// interval pushed into the rolling window. Returns true if a new delta was added.
inline bool record_packet(HostProfile& p, std::size_t bytes, Clock::time_point now) {
    p.bytes_received += bytes;
    ++p.recv_events;
    p.last_seen = now;

    bool new_delta = false;
    if (!p.has_packet) {
        ++p.transactions;
    } else {
        const double gap = std::chrono::duration<double>(now - p.last_packet_time).count();
        if (gap >= kBurstGapSec) {
            p.deltas.push_back(gap);
            if (p.deltas.size() > kDeltaWindow) p.deltas.erase(p.deltas.begin());
            ++p.transactions;
            new_delta = true;
        }
    }
    p.last_packet_time = now;
    p.has_packet = true;
    return new_delta;
}

}  // namespace sentinel
