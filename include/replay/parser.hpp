#pragma once

#include "replay/types.hpp"

#include <zlib.h>

#include <charconv>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace replay {

// Transparent hash for heterogeneous string_view lookup into unordered_map<string, uint32_t>.
struct StringHash {
    using is_transparent = void;
    std::size_t operator()(std::string_view sv) const noexcept {
        return std::hash<std::string_view>{}(sv);
    }
};

// Zero-dependency streaming gzip line reader using a 256 KB internal buffer.
class GzLineReader {
public:
    explicit GzLineReader(const std::string& path) {
        gz_ = gzopen(path.c_str(), "rb");
        if (!gz_) throw std::runtime_error("Failed to open gzip file: " + path);
        gzbuffer(gz_, 256 * 1024);
        buf_.resize(256 * 1024);
    }

    ~GzLineReader() {
        if (gz_) gzclose(gz_);
    }

    GzLineReader(const GzLineReader&) = delete;
    GzLineReader& operator=(const GzLineReader&) = delete;

    // Returns false at EOF. Populates `out` without trailing '\n' or '\r'.
    bool next_line(std::string& out) {
        out.clear();
        while (true) {
            if (pos_ < len_) {
                const char* start = buf_.data() + pos_;
                const std::size_t avail = len_ - pos_;
                const void* nl = std::memchr(start, '\n', avail);
                if (nl != nullptr) {
                    const std::size_t chunk = static_cast<const char*>(nl) - start;
                    out.append(start, chunk);
                    pos_ += chunk + 1;
                    if (!out.empty() && out.back() == '\r') out.pop_back();
                    return true;
                }
                out.append(start, avail);
                pos_ = len_;
            }
            const int n = gzread(gz_, buf_.data(), static_cast<unsigned>(buf_.size()));
            if (n < 0) throw std::runtime_error("zlib read error");
            if (n == 0) {
                if (!out.empty()) {
                    if (out.back() == '\r') out.pop_back();
                    return true;
                }
                return false;
            }
            pos_ = 0;
            len_ = static_cast<std::size_t>(n);
        }
    }

private:
    gzFile gz_{nullptr};
    std::vector<char> buf_;
    std::size_t pos_{0};
    std::size_t len_{0};
};

// Minimal, fast recursive-descent JSON scanner tailored to Kalshi recorded WS NDJSON lines.
// Avoids allocating a DOM or intermediate strings on the hot orderbook_delta path.
class FrameParser {
public:
    std::uint32_t intern_ticker(std::string_view ticker) {
        auto it = ticker_to_id_.find(ticker);
        if (it != ticker_to_id_.end()) return it->second;
        const std::uint32_t id = static_cast<std::uint32_t>(id_to_ticker_.size());
        id_to_ticker_.emplace_back(ticker);
        ticker_to_id_.emplace(id_to_ticker_.back(), id);
        return id;
    }

    [[nodiscard]] const std::vector<std::string>& tickers() const noexcept { return id_to_ticker_; }

    // Parse one NDJSON envelope into a compact WireEvent. Snapshot levels are appended to `arena`.
    bool parse_line(std::string_view line, WireEvent& ev, std::vector<Level>& arena) {
        ev = WireEvent{};
        std::size_t p = 0;
        skip_ws(line, p);
        if (p >= line.size() || line[p] != '{') return false;
        ++p;

        bool is_reset = false;
        bool has_frame = false;

        while (true) {
            skip_ws(line, p);
            if (p >= line.size()) return false;
            if (line[p] == '}') { ++p; break; }
            std::string_view key;
            if (!read_string(line, p, key)) return false;
            if (!expect_char(line, p, ':')) return false;

            if (key == "recv_ms") {
                if (!read_i64(line, p, ev.recv_ms)) return false;
            } else if (key == "conn") {
                std::int64_t v = 0;
                if (!read_i64(line, p, v)) return false;
                ev.conn = static_cast<std::int32_t>(v);
            } else if (key == "event") {
                std::string_view val;
                if (!read_string(line, p, val)) return false;
                if (val == "reset") is_reset = true;
            } else if (key == "frame") {
                if (!parse_frame_obj(line, p, ev, arena)) return false;
                has_frame = true;
            } else {
                if (!skip_value(line, p)) return false;
            }

            skip_ws(line, p);
            if (p < line.size() && line[p] == ',') { ++p; continue; }
            if (p < line.size() && line[p] == '}') { ++p; break; }
            return false;
        }

        if (is_reset) {
            ev.kind = EventKind::Reset;
            return true;
        }
        return has_frame;
    }

private:
    static void skip_ws(std::string_view s, std::size_t& p) noexcept {
        while (p < s.size() && (s[p] == ' ' || s[p] == '\t' || s[p] == '\r' || s[p] == '\n')) ++p;
    }

    static bool expect_char(std::string_view s, std::size_t& p, char c) noexcept {
        skip_ws(s, p);
        if (p >= s.size() || s[p] != c) return false;
        ++p;
        return true;
    }

    static bool read_string(std::string_view s, std::size_t& p, std::string_view& out) noexcept {
        skip_ws(s, p);
        if (p >= s.size() || s[p] != '"') return false;
        ++p;
        const std::size_t start = p;
        while (p < s.size()) {
            if (s[p] == '\\') {
                p += 2;
                if (p > s.size()) return false;
                continue;
            }
            if (s[p] == '"') {
                out = s.substr(start, p - start);
                ++p;
                return true;
            }
            ++p;
        }
        return false;
    }

    static bool read_scalar_token(std::string_view s, std::size_t& p, std::string_view& out) noexcept {
        skip_ws(s, p);
        if (p >= s.size()) return false;
        if (s[p] == '"') return read_string(s, p, out);
        const std::size_t start = p;
        while (p < s.size() && s[p] != ',' && s[p] != '}' && s[p] != ']' &&
               s[p] != ' ' && s[p] != '\t' && s[p] != '\r' && s[p] != '\n') {
            ++p;
        }
        out = s.substr(start, p - start);
        return !out.empty();
    }

    static bool read_i64(std::string_view s, std::size_t& p, std::int64_t& out) noexcept {
        skip_ws(s, p);
        const std::size_t start = p;
        if (p < s.size() && s[p] == '-') ++p;
        while (p < s.size() && s[p] >= '0' && s[p] <= '9') ++p;
        if (p == start) return false;
        auto res = std::from_chars(s.data() + start, s.data() + p, out);
        return res.ec == std::errc{};
    }

    static bool skip_value(std::string_view s, std::size_t& p) noexcept {
        skip_ws(s, p);
        if (p >= s.size()) return false;
        const char c = s[p];
        if (c == '"') {
            std::string_view tmp;
            return read_string(s, p, tmp);
        }
        if (c == '{' || c == '[') {
            int depth = 0;
            bool in_str = false;
            while (p < s.size()) {
                const char ch = s[p++];
                if (in_str) {
                    if (ch == '\\') {
                        if (p >= s.size()) return false;
                        ++p;
                    } else if (ch == '"') {
                        in_str = false;
                    }
                } else {
                    if (ch == '"') in_str = true;
                    else if (ch == '{' || ch == '[') ++depth;
                    else if (ch == '}' || ch == ']') {
                        if (--depth == 0) return true;
                    }
                }
            }
            return false;
        }
        while (p < s.size() && s[p] != ',' && s[p] != '}' && s[p] != ']' &&
               s[p] != ' ' && s[p] != '\t' && s[p] != '\r' && s[p] != '\n') {
            ++p;
        }
        return true;
    }

    static bool parse_level_array(std::string_view s, std::size_t& p, bool is_dollars,
                                  std::vector<Level>& arena, std::uint32_t& out_offset,
                                  std::uint32_t& out_count) {
        skip_ws(s, p);
        if (p < s.size() && s.substr(p, 4) == "null") {
            p += 4;
            out_offset = 0;
            out_count = 0;
            return true;
        }
        if (!expect_char(s, p, '[')) return false;
        out_offset = static_cast<std::uint32_t>(arena.size());
        out_count = 0;
        while (true) {
            skip_ws(s, p);
            if (p >= s.size()) return false;
            if (s[p] == ']') { ++p; return true; }
            if (!expect_char(s, p, '[')) return false;
            std::string_view p_tok, q_tok;
            if (!read_scalar_token(s, p, p_tok)) return false;
            if (!expect_char(s, p, ',')) return false;
            if (!read_scalar_token(s, p, q_tok)) return false;
            if (!expect_char(s, p, ']')) return false;
            const auto tick = parse_price_tick(p_tok, is_dollars);
            const auto qty = parse_qty(q_tok);
            if (!tick.has_value() || !qty.has_value()) return false;
            arena.push_back(Level{*tick, *qty});
            ++out_count;
            skip_ws(s, p);
            if (p < s.size() && s[p] == ',') { ++p; continue; }
            if (p < s.size() && s[p] == ']') { ++p; return true; }
            return false;
        }
    }

    bool parse_frame_obj(std::string_view s, std::size_t& p, WireEvent& ev,
                         std::vector<Level>& arena) {
        if (!expect_char(s, p, '{')) return false;
        std::string_view type_sv;
        bool has_msg = false;
        std::size_t msg_start = 0;
        std::size_t msg_end = 0;

        while (true) {
            skip_ws(s, p);
            if (p >= s.size()) return false;
            if (s[p] == '}') { ++p; break; }
            std::string_view key;
            if (!read_string(s, p, key)) return false;
            if (!expect_char(s, p, ':')) return false;

            if (key == "type") {
                if (!read_string(s, p, type_sv)) return false;
            } else if (key == "sid") {
                std::int64_t v = -1;
                if (!read_i64(s, p, v)) return false;
                ev.sid = static_cast<std::int32_t>(v);
            } else if (key == "seq") {
                if (!read_i64(s, p, ev.seq)) return false;
            } else if (key == "msg") {
                skip_ws(s, p);
                msg_start = p;
                if (!skip_value(s, p)) return false;
                msg_end = p;
                has_msg = true;
            } else {
                if (!skip_value(s, p)) return false;
            }

            skip_ws(s, p);
            if (p < s.size() && s[p] == ',') { ++p; continue; }
            if (p < s.size() && s[p] == '}') { ++p; break; }
            return false;
        }

        if (type_sv == "orderbook_delta") {
            ev.kind = EventKind::Delta;
            if (!has_msg) return false;
            return parse_delta_msg(s.substr(msg_start, msg_end - msg_start), ev);
        }
        if (type_sv == "orderbook_snapshot") {
            ev.kind = EventKind::Snapshot;
            if (!has_msg) return false;
            return parse_snapshot_msg(s.substr(msg_start, msg_end - msg_start), ev, arena);
        }
        if (type_sv == "subscribed") {
            if (!has_msg) return true;
            return parse_subscribed_msg(s.substr(msg_start, msg_end - msg_start), ev);
        }
        if (type_sv == "unsubscribed") {
            ev.kind = EventKind::Reset;
            return true;
        }
        if (ev.seq >= 0) {
            ev.kind = EventKind::ControlSeq;
        } else {
            ev.kind = EventKind::Ignore;
        }
        return true;
    }

    bool parse_subscribed_msg(std::string_view s, WireEvent& ev) {
        std::size_t p = 0;
        if (!expect_char(s, p, '{')) return false;
        bool is_ob = false;
        std::int32_t msg_sid = -1;
        while (true) {
            skip_ws(s, p);
            if (p >= s.size()) return false;
            if (s[p] == '}') { ++p; break; }
            std::string_view key;
            if (!read_string(s, p, key)) return false;
            if (!expect_char(s, p, ':')) return false;
            if (key == "channel") {
                std::string_view ch;
                if (!read_string(s, p, ch)) return false;
                if (ch == "orderbook_delta") is_ob = true;
            } else if (key == "sid") {
                std::int64_t v = -1;
                if (!read_i64(s, p, v)) return false;
                msg_sid = static_cast<std::int32_t>(v);
            } else {
                if (!skip_value(s, p)) return false;
            }
            skip_ws(s, p);
            if (p < s.size() && s[p] == ',') { ++p; continue; }
            if (p < s.size() && s[p] == '}') { ++p; break; }
            return false;
        }
        if (is_ob && msg_sid >= 0) {
            ev.kind = EventKind::Subscribed;
            ev.sid = msg_sid;
        } else if (ev.seq >= 0) {
            ev.kind = EventKind::ControlSeq;
        }
        return true;
    }

    bool parse_delta_msg(std::string_view s, WireEvent& ev) {
        std::size_t p = 0;
        if (!expect_char(s, p, '{')) return false;
        bool got_ticker = false, got_side = false, got_price = false, got_delta = false;
        bool price_from_dollars = false, delta_from_fp = false;

        while (true) {
            skip_ws(s, p);
            if (p >= s.size()) return false;
            if (s[p] == '}') { ++p; break; }
            std::string_view key;
            if (!read_string(s, p, key)) return false;
            if (!expect_char(s, p, ':')) return false;

            if (key == "market_ticker") {
                std::string_view t;
                if (!read_string(s, p, t)) return false;
                ev.market_id = intern_ticker(t);
                got_ticker = true;
            } else if (key == "side") {
                std::string_view sv;
                if (!read_string(s, p, sv)) return false;
                if (sv == "yes") ev.side = Side::Yes;
                else if (sv == "no") ev.side = Side::No;
                else return false;
                got_side = true;
            } else if (key == "price_dollars") {
                std::string_view tok;
                if (!read_scalar_token(s, p, tok)) return false;
                const auto tk = parse_price_tick(tok, true);
                if (!tk.has_value()) return false;
                ev.price_tick = *tk;
                got_price = true;
                price_from_dollars = true;
            } else if (key == "price" && !price_from_dollars) {
                std::string_view tok;
                if (!read_scalar_token(s, p, tok)) return false;
                const auto tk = parse_price_tick(tok, false);
                if (!tk.has_value()) return false;
                ev.price_tick = *tk;
                got_price = true;
            } else if (key == "delta_fp") {
                std::string_view tok;
                if (!read_scalar_token(s, p, tok)) return false;
                const auto q = parse_qty(tok);
                if (!q.has_value()) return false;
                ev.delta_qty = *q;
                got_delta = true;
                delta_from_fp = true;
            } else if (key == "delta" && !delta_from_fp) {
                std::string_view tok;
                if (!read_scalar_token(s, p, tok)) return false;
                const auto q = parse_qty(tok);
                if (!q.has_value()) return false;
                ev.delta_qty = *q;
                got_delta = true;
            } else if (key == "sid" && ev.sid < 0) {
                std::int64_t v = -1;
                if (!read_i64(s, p, v)) return false;
                ev.sid = static_cast<std::int32_t>(v);
            } else {
                if (!skip_value(s, p)) return false;
            }

            skip_ws(s, p);
            if (p < s.size() && s[p] == ',') { ++p; continue; }
            if (p < s.size() && s[p] == '}') { ++p; break; }
            return false;
        }
        return got_ticker && got_side && got_price && got_delta;
    }

    bool parse_snapshot_msg(std::string_view s, WireEvent& ev, std::vector<Level>& arena) {
        std::size_t p = 0;
        if (!expect_char(s, p, '{')) return false;
        bool got_ticker = false;
        int yes_prio = 0, no_prio = 0;  // 3=dollars_fp, 2=dollars, 1=cents

        while (true) {
            skip_ws(s, p);
            if (p >= s.size()) return false;
            if (s[p] == '}') { ++p; break; }
            std::string_view key;
            if (!read_string(s, p, key)) return false;
            if (!expect_char(s, p, ':')) return false;

            if (key == "market_ticker") {
                std::string_view t;
                if (!read_string(s, p, t)) return false;
                ev.market_id = intern_ticker(t);
                got_ticker = true;
            } else if (key == "yes_dollars_fp" && yes_prio < 3) {
                if (!parse_level_array(s, p, true, arena, ev.yes_offset, ev.yes_count)) return false;
                yes_prio = 3;
            } else if (key == "yes_dollars" && yes_prio < 2) {
                if (!parse_level_array(s, p, true, arena, ev.yes_offset, ev.yes_count)) return false;
                yes_prio = 2;
            } else if (key == "yes" && yes_prio < 1) {
                if (!parse_level_array(s, p, false, arena, ev.yes_offset, ev.yes_count)) return false;
                yes_prio = 1;
            } else if (key == "no_dollars_fp" && no_prio < 3) {
                if (!parse_level_array(s, p, true, arena, ev.no_offset, ev.no_count)) return false;
                no_prio = 3;
            } else if (key == "no_dollars" && no_prio < 2) {
                if (!parse_level_array(s, p, true, arena, ev.no_offset, ev.no_count)) return false;
                no_prio = 2;
            } else if (key == "no" && no_prio < 1) {
                if (!parse_level_array(s, p, false, arena, ev.no_offset, ev.no_count)) return false;
                no_prio = 1;
            } else if (key == "sid" && ev.sid < 0) {
                std::int64_t v = -1;
                if (!read_i64(s, p, v)) return false;
                ev.sid = static_cast<std::int32_t>(v);
            } else {
                if (!skip_value(s, p)) return false;
            }

            skip_ws(s, p);
            if (p < s.size() && s[p] == ',') { ++p; continue; }
            if (p < s.size() && s[p] == '}') { ++p; break; }
            return false;
        }
        return got_ticker;
    }

    std::vector<std::string> id_to_ticker_;
    std::unordered_map<std::string, std::uint32_t, StringHash, std::equal_to<>> ticker_to_id_;
};

}  // namespace replay
