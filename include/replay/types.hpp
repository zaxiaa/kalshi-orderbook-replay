#pragma once

#include <cstdint>
#include <limits>
#include <optional>
#include <string_view>
#include <vector>

namespace replay {

// Kalshi prices lie in [0.0000, 1.0000] with at most 4 decimal places (0.01c = 1 tick).
using PriceTick = std::uint16_t;
inline constexpr PriceTick kMaxTick = 10'000;
inline constexpr std::size_t kNumTicks = kMaxTick + 1;
inline constexpr PriceTick kNoTick = std::numeric_limits<PriceTick>::max();

// Fixed-point 1e-4 contracts to eliminate floating-point dust on fractional fills.
using Qty = std::int64_t;
inline constexpr Qty kQtyScale = 10'000;
inline constexpr std::uint32_t kInvalidMarket = std::numeric_limits<std::uint32_t>::max();

enum class Side : std::uint8_t {
    Yes = 0,
    No = 1,
};

struct Level {
    PriceTick price_tick{};
    Qty qty{};

    bool operator==(const Level&) const = default;
};

struct TopOfBook {
    // Sorted descending by YES bid price (best bid first).
    std::vector<Level> bids;
    // Sorted ascending by YES ask price (10000 - no_bid_tick; best ask first).
    std::vector<Level> asks;

    bool operator==(const TopOfBook&) const = default;
};

// Parse a decimal string into fixed-point scaled by 10^4 (up to 4 fractional digits).
inline std::optional<std::int64_t> parse_fixed4(std::string_view sv) noexcept {
    if (sv.empty()) return std::nullopt;
    std::size_t i = 0;
    bool neg = false;
    if (sv[i] == '-') {
        neg = true;
        ++i;
    } else if (sv[i] == '+') {
        ++i;
    }
    if (i >= sv.size()) return std::nullopt;

    std::int64_t whole = 0;
    bool saw_digit = false;
    constexpr std::int64_t kMaxWhole = std::numeric_limits<std::int64_t>::max() / kQtyScale - 1;
    while (i < sv.size() && sv[i] >= '0' && sv[i] <= '9') {
        saw_digit = true;
        const int d = sv[i] - '0';
        if (whole > (kMaxWhole - d) / 10) return std::nullopt;
        whole = whole * 10 + d;
        ++i;
    }

    std::int64_t frac = 0;
    int frac_digits = 0;
    if (i < sv.size() && sv[i] == '.') {
        ++i;
        while (i < sv.size() && sv[i] >= '0' && sv[i] <= '9') {
            saw_digit = true;
            const int d = sv[i] - '0';
            if (frac_digits < 4) {
                frac = frac * 10 + d;
                ++frac_digits;
            } else if (d != 0) {
                return std::nullopt;  // Reject precision beyond 1e-4.
            }
            ++i;
        }
    }
    if (!saw_digit || i != sv.size()) return std::nullopt;
    while (frac_digits < 4) {
        frac *= 10;
        ++frac_digits;
    }
    const std::int64_t val = whole * kQtyScale + frac;
    return neg ? -val : val;
}

// Parse dollar string ("0.4000") or legacy cent string ("40") into PriceTick in [0, 10000].
inline std::optional<PriceTick> parse_price_tick(std::string_view sv, bool is_dollars) noexcept {
    const auto raw = parse_fixed4(sv);
    if (!raw.has_value() || *raw < 0) return std::nullopt;
    std::int64_t tick = *raw;
    if (!is_dollars) {
        if (tick % 100 != 0) return std::nullopt;
        tick /= 100;
    }
    if (tick < 0 || tick > static_cast<std::int64_t>(kMaxTick)) return std::nullopt;
    return static_cast<PriceTick>(tick);
}

inline std::optional<Qty> parse_qty(std::string_view sv) noexcept {
    return parse_fixed4(sv);
}

enum class EventKind : std::uint8_t {
    Ignore = 0,
    Reset = 1,
    Subscribed = 2,
    ControlSeq = 3,
    Snapshot = 4,
    Delta = 5,
};

// Compact POD event suitable for zero-allocation SPSC ring buffer transport.
// For Snapshot events, yes/no levels are stored in an external arena slice [offset, offset+count).
struct WireEvent {
    std::int64_t recv_ms{};
    std::int64_t seq{-1};
    std::int32_t conn{};
    std::int32_t sid{-1};
    std::uint32_t market_id{kInvalidMarket};
    EventKind kind{EventKind::Ignore};
    Side side{Side::Yes};
    PriceTick price_tick{};
    Qty delta_qty{};
    std::uint32_t yes_offset{};
    std::uint32_t yes_count{};
    std::uint32_t no_offset{};
    std::uint32_t no_count{};
};

static_assert(std::is_trivially_copyable_v<WireEvent>);

}  // namespace replay
