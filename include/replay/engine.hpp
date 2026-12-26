#pragma once

#include "replay/order_book.hpp"
#include "replay/types.hpp"

#include <algorithm>
#include <cstdint>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <string>
#include <vector>

namespace replay {

struct ReplayStats {
    std::uint64_t lines{0};
    std::uint64_t snapshots{0};
    std::uint64_t deltas{0};
    std::uint64_t gaps{0};
    std::uint64_t resets{0};
    std::uint64_t invalid_updates{0};
    std::uint64_t subcent_deltas{0};
};

// Replays parsed WireEvents into a dense vector of BookT indexed by market_id.
// Enforces exact per-connection sequence continuity matching Python's ws_record.py.
template <typename BookT>
class ReplayEngine {
public:
    void reserve_markets(std::size_t n) { books_.reserve(n); }

    void reset_all() noexcept {
        for (auto& b : books_) b.clear();
        cur_sid_ = -1;
        cur_seq_ = -1;
    }

    void apply(const WireEvent& ev, const std::vector<Level>& arena) {
        ++stats_.lines;
        if (ev.conn != cur_conn_) {
            reset_all();
            cur_conn_ = ev.conn;
        }
        if (ev.kind == EventKind::Reset) {
            reset_all();
            ++stats_.resets;
            return;
        }
        if (ev.kind == EventKind::Subscribed) {
            cur_sid_ = ev.sid;
            cur_seq_ = -1;
            return;
        }
        if (ev.kind == EventKind::Ignore) return;

        // Shared sequence check across all sequenced frames on the active sid.
        if (cur_sid_ >= 0 && ev.sid == cur_sid_ && ev.seq >= 0) {
            if (cur_seq_ >= 0 && ev.seq != cur_seq_ + 1) {
                ++stats_.gaps;
                for (auto& b : books_) b.clear();
                cur_seq_ = -1;
                return;
            }
            cur_seq_ = ev.seq;
        }

        if (ev.kind == EventKind::ControlSeq) return;
        if (ev.market_id == kInvalidMarket) return;

        if (ev.market_id >= books_.size()) {
            books_.resize(ev.market_id + 1);
        }

        if (ev.kind == EventKind::Snapshot) {
            const std::span<const Level> yes_s(arena.data() + ev.yes_offset, ev.yes_count);
            const std::span<const Level> no_s(arena.data() + ev.no_offset, ev.no_count);
            if (!books_[ev.market_id].apply_snapshot(yes_s, no_s)) {
                ++stats_.invalid_updates;
                reset_all();
                return;
            }
            ++stats_.snapshots;
        } else if (ev.kind == EventKind::Delta) {
            if (!books_[ev.market_id].has_book()) return;
            if (ev.price_tick % 100 != 0) ++stats_.subcent_deltas;
            if (!books_[ev.market_id].apply_delta(ev.side, ev.price_tick, ev.delta_qty)) {
                ++stats_.invalid_updates;
                reset_all();
                return;
            }
            ++stats_.deltas;
        }
    }

    [[nodiscard]] const ReplayStats& stats() const noexcept { return stats_; }
    [[nodiscard]] const std::vector<BookT>& books() const noexcept { return books_; }

    // Dump active books as JSON matching tools/verify_parity.py --compare.
    void dump_json(const std::string& path, const std::vector<std::string>& tickers,
                   std::size_t depth = 10) const {
        std::vector<std::pair<std::string, std::uint32_t>> active;
        active.reserve(books_.size());
        for (std::uint32_t id = 0; id < books_.size() && id < tickers.size(); ++id) {
            if (books_[id].has_book()) active.emplace_back(tickers[id], id);
        }
        std::sort(active.begin(), active.end(),
                  [](const auto& a, const auto& b) { return a.first < b.first; });

        std::ofstream out(path);
        out << "{\n  \"stats\": {"
            << "\"lines\": " << stats_.lines
            << ", \"snapshots\": " << stats_.snapshots
            << ", \"deltas\": " << stats_.deltas
            << ", \"gaps\": " << stats_.gaps
            << ", \"resets\": " << stats_.resets << "},\n"
            << "  \"books\": {\n";
        for (std::size_t i = 0; i < active.size(); ++i) {
            const auto& [name, id] = active[i];
            const TopOfBook top = books_[id].top_levels(depth);
            out << "    \"" << name << "\": {\"bids\": ";
            write_levels(out, top.bids);
            out << ", \"asks\": ";
            write_levels(out, top.asks);
            out << "}" << (i + 1 < active.size() ? "," : "") << "\n";
        }
        out << "  }\n}\n";
    }

private:
    static void write_fixed(std::ostream& os, std::int64_t val, std::int64_t scale) {
        const std::int64_t whole = val / scale;
        std::int64_t frac = val % scale;
        if (frac == 0) {
            os << whole << ".0";
            return;
        }
        char buf[8];
        int width = 4;
        for (int k = width - 1; k >= 0; --k) {
            buf[k] = static_cast<char>('0' + (frac % 10));
            frac /= 10;
        }
        while (width > 1 && buf[width - 1] == '0') --width;
        os << whole << '.';
        os.write(buf, width);
    }

    static void write_levels(std::ostream& os, const std::vector<Level>& levels) {
        os << '[';
        for (std::size_t i = 0; i < levels.size(); ++i) {
            if (i > 0) os << ", ";
            os << '[';
            write_fixed(os, levels[i].price_tick, 10'000);
            os << ", ";
            write_fixed(os, levels[i].qty, kQtyScale);
            os << ']';
        }
        os << ']';
    }

    std::vector<BookT> books_;
    ReplayStats stats_;
    std::int32_t cur_conn_{-1};
    std::int32_t cur_sid_{-1};
    std::int64_t cur_seq_{-1};
};

}  // namespace replay
