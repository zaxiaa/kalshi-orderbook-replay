#pragma once

#include "replay/types.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <functional>
#include <map>
#include <span>
#include <vector>

namespace replay {

// General 10,001-tick flat array order book with 64-bit occupancy bitsets.
//   - apply_delta: O(1) direct array access + bitset toggle, zero heap allocations.
//   - clear / apply_snapshot: O(occupied levels) via bitset clearing, avoids 160 KB memset.
//   - top_levels(k): O(k) descending scan over 157 uint64_t words using C++20 std::countl_zero.
class FlatArrayBook {
public:
    static constexpr std::size_t kBitWords = (kNumTicks + 63) / 64;  // 157 words (1.25 KB)

    void clear() noexcept {
        clear_side(yes_qty_, yes_bits_);
        clear_side(no_qty_, no_bits_);
        has_book_ = false;
    }

    [[nodiscard]] bool has_book() const noexcept { return has_book_; }

    bool apply_snapshot(std::span<const Level> yes_levels, std::span<const Level> no_levels) noexcept {
        clear();
        if (!load_side(yes_levels, yes_qty_, yes_bits_) || !load_side(no_levels, no_qty_, no_bits_)) {
            clear();
            return false;
        }
        has_book_ = true;
        return true;
    }

    bool apply_delta(Side side, PriceTick tick, Qty delta_qty) noexcept {
        if (!has_book_ || tick > kMaxTick) return false;
        auto& qty_arr = (side == Side::Yes) ? yes_qty_ : no_qty_;
        auto& bits = (side == Side::Yes) ? yes_bits_ : no_bits_;
        const Qty next = qty_arr[tick] + delta_qty;
        if (next < 0) return false;
        qty_arr[tick] = next;
        const std::size_t word = tick >> 6;
        const std::uint64_t mask = std::uint64_t{1} << (tick & 63);
        if (next > 0) {
            bits[word] |= mask;
        } else {
            bits[word] &= ~mask;
        }
        return true;
    }

    [[nodiscard]] PriceTick best_yes_tick() const noexcept {
        return highest_tick(yes_bits_);
    }

    [[nodiscard]] PriceTick best_no_tick() const noexcept {
        return highest_tick(no_bits_);
    }

    [[nodiscard]] TopOfBook top_levels(std::size_t depth = 10) const {
        TopOfBook out;
        out.bids.reserve(depth);
        out.asks.reserve(depth);
        collect_top(yes_qty_, yes_bits_, depth, false, out.bids);
        collect_top(no_qty_, no_bits_, depth, true, out.asks);
        return out;
    }

private:
    static void clear_side(std::array<Qty, kNumTicks>& qty,
                           std::array<std::uint64_t, kBitWords>& bits) noexcept {
        for (std::size_t w = 0; w < kBitWords; ++w) {
            std::uint64_t word = bits[w];
            if (word == 0) continue;
            bits[w] = 0;
            const std::size_t base = w << 6;
            while (word != 0) {
                const unsigned bit = static_cast<unsigned>(std::countr_zero(word));
                qty[base + bit] = 0;
                word &= (word - 1);
            }
        }
    }

    static bool load_side(std::span<const Level> levels,
                          std::array<Qty, kNumTicks>& qty,
                          std::array<std::uint64_t, kBitWords>& bits) noexcept {
        for (const auto& lv : levels) {
            if (lv.price_tick > kMaxTick || lv.qty < 0) return false;
            const std::size_t word = lv.price_tick >> 6;
            const std::uint64_t mask = std::uint64_t{1} << (lv.price_tick & 63);
            if ((bits[word] & mask) != 0) return false;  // Duplicate tick in snapshot.
            if (lv.qty > 0) {
                qty[lv.price_tick] = lv.qty;
                bits[word] |= mask;
            }
        }
        return true;
    }

    static PriceTick highest_tick(const std::array<std::uint64_t, kBitWords>& bits) noexcept {
        for (std::size_t w = kBitWords; w-- > 0;) {
            const std::uint64_t word = bits[w];
            if (word != 0) {
                const unsigned highest_bit = 63U - static_cast<unsigned>(std::countl_zero(word));
                return static_cast<PriceTick>((w << 6) + highest_bit);
            }
        }
        return kNoTick;
    }

    static void collect_top(const std::array<Qty, kNumTicks>& qty,
                            const std::array<std::uint64_t, kBitWords>& bits,
                            std::size_t depth, bool invert_to_ask,
                            std::vector<Level>& dst) {
        if (depth == 0) return;
        for (std::size_t w = kBitWords; w-- > 0 && dst.size() < depth;) {
            std::uint64_t word = bits[w];
            while (word != 0 && dst.size() < depth) {
                const unsigned hi = 63U - static_cast<unsigned>(std::countl_zero(word));
                const PriceTick tick = static_cast<PriceTick>((w << 6) + hi);
                const PriceTick out_tick = invert_to_ask ? static_cast<PriceTick>(kMaxTick - tick) : tick;
                dst.push_back(Level{out_tick, qty[tick]});
                word &= ~(std::uint64_t{1} << hi);
            }
        }
    }

    std::array<Qty, kNumTicks> yes_qty_{};
    std::array<Qty, kNumTicks> no_qty_{};
    std::array<std::uint64_t, kBitWords> yes_bits_{};
    std::array<std::uint64_t, kBitWords> no_bits_{};
    bool has_book_{false};
};

// Cache-compact hybrid book: 101-entry flat cent array (~1.6 KB/book, fits 4,300+ markets in L3)
// with an exact sorted sub-cent overflow vector for any tick not divisible by 100 (0.01 USD).
class CompactCentBook {
public:
    static constexpr std::size_t kCentLevels = 101;  // 0c..100c

    void clear() noexcept {
        clear_cent_side(yes_cent_, yes_lo_, yes_hi_, yes_sub_);
        clear_cent_side(no_cent_, no_lo_, no_hi_, no_sub_);
        has_book_ = false;
    }

    [[nodiscard]] bool has_book() const noexcept { return has_book_; }

    bool apply_snapshot(std::span<const Level> yes_levels, std::span<const Level> no_levels) {
        clear();
        if (!load_side(yes_levels, yes_cent_, yes_lo_, yes_hi_, yes_sub_) ||
            !load_side(no_levels, no_cent_, no_lo_, no_hi_, no_sub_)) {
            clear();
            return false;
        }
        has_book_ = true;
        return true;
    }

    bool apply_delta(Side side, PriceTick tick, Qty delta_qty) {
        if (!has_book_ || tick > kMaxTick) return false;
        auto& cent = (side == Side::Yes) ? yes_cent_ : no_cent_;
        auto& lo = (side == Side::Yes) ? yes_lo_ : no_lo_;
        auto& hi = (side == Side::Yes) ? yes_hi_ : no_hi_;
        auto& sub = (side == Side::Yes) ? yes_sub_ : no_sub_;
        if (tick % 100 == 0) {
            const std::size_t c = tick / 100;
            const Qty next = cent[c] + delta_qty;
            if (next < 0) return false;
            cent[c] = next;
            set_bit(lo, hi, c, next > 0);
            return true;
        }
        auto it = std::lower_bound(sub.begin(), sub.end(), tick,
                                   [](const Level& lv, PriceTick t) { return lv.price_tick > t; });
        if (it != sub.end() && it->price_tick == tick) {
            const Qty next = it->qty + delta_qty;
            if (next < 0) return false;
            if (next == 0) {
                sub.erase(it);
            } else {
                it->qty = next;
            }
            return true;
        }
        if (delta_qty < 0) return false;
        if (delta_qty > 0) sub.insert(it, Level{tick, delta_qty});
        return true;
    }

    [[nodiscard]] TopOfBook top_levels(std::size_t depth = 10) const {
        TopOfBook out;
        out.bids.reserve(depth);
        out.asks.reserve(depth);
        collect_top(yes_cent_, yes_lo_, yes_hi_, yes_sub_, depth, false, out.bids);
        collect_top(no_cent_, no_lo_, no_hi_, no_sub_, depth, true, out.asks);
        return out;
    }

private:
    static void set_bit(std::uint64_t& lo, std::uint64_t& hi, std::size_t c, bool on) noexcept {
        if (c < 64) {
            const std::uint64_t m = std::uint64_t{1} << c;
            lo = on ? (lo | m) : (lo & ~m);
        } else {
            const std::uint64_t m = std::uint64_t{1} << (c - 64);
            hi = on ? (hi | m) : (hi & ~m);
        }
    }

    static bool has_bit(std::uint64_t lo, std::uint64_t hi, std::size_t c) noexcept {
        return (c < 64) ? (((lo >> c) & 1ULL) != 0) : (((hi >> (c - 64)) & 1ULL) != 0);
    }

    static void clear_cent_side(std::array<Qty, kCentLevels>& cent,
                                std::uint64_t& lo, std::uint64_t& hi,
                                std::vector<Level>& sub) noexcept {
        while (lo != 0) {
            const unsigned b = static_cast<unsigned>(std::countr_zero(lo));
            cent[b] = 0;
            lo &= (lo - 1);
        }
        while (hi != 0) {
            const unsigned b = static_cast<unsigned>(std::countr_zero(hi));
            cent[64 + b] = 0;
            hi &= (hi - 1);
        }
        sub.clear();
    }

    static bool load_side(std::span<const Level> levels,
                          std::array<Qty, kCentLevels>& cent,
                          std::uint64_t& lo, std::uint64_t& hi,
                          std::vector<Level>& sub) {
        for (const auto& lv : levels) {
            if (lv.price_tick > kMaxTick || lv.qty < 0) return false;
            if (lv.price_tick % 100 == 0) {
                const std::size_t c = lv.price_tick / 100;
                if (has_bit(lo, hi, c)) return false;
                if (lv.qty > 0) {
                    cent[c] = lv.qty;
                    set_bit(lo, hi, c, true);
                }
            } else {
                auto it = std::lower_bound(sub.begin(), sub.end(), lv.price_tick,
                                           [](const Level& x, PriceTick t) { return x.price_tick > t; });
                if (it != sub.end() && it->price_tick == lv.price_tick) return false;
                if (lv.qty > 0) sub.insert(it, lv);
            }
        }
        return true;
    }

    static void collect_top(const std::array<Qty, kCentLevels>& cent,
                            std::uint64_t lo, std::uint64_t hi,
                            const std::vector<Level>& sub,
                            std::size_t depth, bool invert_to_ask,
                            std::vector<Level>& dst) {
        if (depth == 0) return;
        std::size_t sub_idx = 0;
        auto next_cent = [&]() -> std::pair<PriceTick, Qty> {
            if (hi != 0) {
                const unsigned b = 63U - static_cast<unsigned>(std::countl_zero(hi));
                hi &= ~(std::uint64_t{1} << b);
                const std::size_t c = 64 + b;
                return {static_cast<PriceTick>(c * 100), cent[c]};
            }
            if (lo != 0) {
                const unsigned b = 63U - static_cast<unsigned>(std::countl_zero(lo));
                lo &= ~(std::uint64_t{1} << b);
                return {static_cast<PriceTick>(b * 100), cent[b]};
            }
            return {kNoTick, 0};
        };

        auto cur_cent = next_cent();
        while (dst.size() < depth && (cur_cent.first != kNoTick || sub_idx < sub.size())) {
            bool take_cent = false;
            if (cur_cent.first != kNoTick && sub_idx < sub.size()) {
                take_cent = cur_cent.first > sub[sub_idx].price_tick;
            } else {
                take_cent = (cur_cent.first != kNoTick);
            }
            PriceTick tick{};
            Qty q{};
            if (take_cent) {
                tick = cur_cent.first;
                q = cur_cent.second;
                cur_cent = next_cent();
            } else {
                tick = sub[sub_idx].price_tick;
                q = sub[sub_idx].qty;
                ++sub_idx;
            }
            const PriceTick out_tick = invert_to_ask ? static_cast<PriceTick>(kMaxTick - tick) : tick;
            dst.push_back(Level{out_tick, q});
        }
    }

    std::array<Qty, kCentLevels> yes_cent_{};
    std::array<Qty, kCentLevels> no_cent_{};
    std::uint64_t yes_lo_{0};
    std::uint64_t yes_hi_{0};
    std::uint64_t no_lo_{0};
    std::uint64_t no_hi_{0};
    std::vector<Level> yes_sub_;
    std::vector<Level> no_sub_;
    bool has_book_{false};
};

// Baseline std::map order book for head-to-head cache & allocator benchmarking.
class MapOrderBook {
public:
    void clear() noexcept {
        yes_.clear();
        no_.clear();
        has_book_ = false;
    }

    [[nodiscard]] bool has_book() const noexcept { return has_book_; }

    bool apply_snapshot(std::span<const Level> yes_levels, std::span<const Level> no_levels) {
        clear();
        for (const auto& lv : yes_levels) {
            if (lv.price_tick > kMaxTick || lv.qty < 0) { clear(); return false; }
            if (lv.qty > 0 && !yes_.emplace(lv.price_tick, lv.qty).second) { clear(); return false; }
        }
        for (const auto& lv : no_levels) {
            if (lv.price_tick > kMaxTick || lv.qty < 0) { clear(); return false; }
            if (lv.qty > 0 && !no_.emplace(lv.price_tick, lv.qty).second) { clear(); return false; }
        }
        has_book_ = true;
        return true;
    }

    bool apply_delta(Side side, PriceTick tick, Qty delta_qty) {
        if (!has_book_ || tick > kMaxTick) return false;
        auto& book = (side == Side::Yes) ? yes_ : no_;
        auto it = book.find(tick);
        if (it == book.end()) {
            if (delta_qty < 0) return false;
            if (delta_qty > 0) book.emplace(tick, delta_qty);
            return true;
        }
        const Qty next = it->second + delta_qty;
        if (next < 0) return false;
        if (next == 0) {
            book.erase(it);
        } else {
            it->second = next;
        }
        return true;
    }

    [[nodiscard]] TopOfBook top_levels(std::size_t depth = 10) const {
        TopOfBook out;
        out.bids.reserve(depth);
        out.asks.reserve(depth);
        for (const auto& [tick, qty] : yes_) {
            if (out.bids.size() == depth) break;
            out.bids.push_back(Level{tick, qty});
        }
        for (const auto& [tick, qty] : no_) {
            if (out.asks.size() == depth) break;
            out.asks.push_back(Level{static_cast<PriceTick>(kMaxTick - tick), qty});
        }
        return out;
    }

private:
    std::map<PriceTick, Qty, std::greater<PriceTick>> yes_;
    std::map<PriceTick, Qty, std::greater<PriceTick>> no_;
    bool has_book_{false};
};

}  // namespace replay
