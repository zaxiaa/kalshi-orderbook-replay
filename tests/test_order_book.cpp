#include "replay/engine.hpp"
#include "replay/order_book.hpp"
#include "replay/parser.hpp"
#include "replay/spsc_ring_buffer.hpp"
#include "replay/types.hpp"

#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <random>
#include <thread>
#include <vector>

#define CHECK(expr)                                                                 \
    do {                                                                            \
        if (!(expr)) {                                                              \
            std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " \
                      << #expr << "\n";                                             \
            std::exit(1);                                                           \
        }                                                                           \
    } while (0)

namespace {

void test_fixed_point_parsing() {
    using namespace replay;
    CHECK(parse_price_tick("0.4000", true) == 4000);
    CHECK(parse_price_tick("0.0001", true) == 1);
    CHECK(parse_price_tick("1.0000", true) == 10000);
    CHECK(parse_price_tick("0", true) == 0);
    CHECK(parse_price_tick("40", false) == 4000);
    CHECK(!parse_price_tick("1.0001", true).has_value());
    CHECK(!parse_price_tick("-0.01", true).has_value());
    CHECK(!parse_price_tick("0.12345", true).has_value());
    CHECK(!parse_price_tick("NaN", true).has_value());

    CHECK(parse_qty("10.25") == 102500);
    CHECK(parse_qty("-10.25") == -102500);
    CHECK(parse_qty("0.10") == 1000);
    CHECK(parse_qty("0.20") == 2000);
    CHECK(*parse_qty("0.10") + *parse_qty("0.20") + *parse_qty("-0.30") == 0);
}

template <typename BookT>
void test_book_invariants() {
    using namespace replay;
    BookT b;
    CHECK(!b.has_book());
    // Delta before snapshot must fail.
    CHECK(!b.apply_delta(Side::Yes, 4000, 10000));

    // Snapshot & top_levels.
    const std::vector<Level> yes_lv = {{4000, 102500}, {3000, 50000}, {4050, 10000}};
    const std::vector<Level> no_lv = {{5500, 205000}, {5525, 30000}};
    CHECK(b.apply_snapshot(yes_lv, no_lv));
    CHECK(b.has_book());
    auto top = b.top_levels(10);
    CHECK(top.bids.size() == 3);
    CHECK((top.bids[0] == Level{4050, 10000}));
    CHECK((top.bids[1] == Level{4000, 102500}));
    CHECK((top.bids[2] == Level{3000, 50000}));
    CHECK(top.asks.size() == 2);
    CHECK((top.asks[0] == Level{4475, 30000}));  // 10000 - 5525
    CHECK((top.asks[1] == Level{4500, 205000})); // 10000 - 5500

    // Fractional zeroing leaves no dust.
    CHECK(b.apply_delta(Side::Yes, 4100, 1000));
    CHECK(b.apply_delta(Side::Yes, 4100, 2000));
    CHECK(b.apply_delta(Side::Yes, 4100, -3000));
    CHECK(b.top_levels(1).bids[0].price_tick == 4050);

    // Negative resulting quantity must fail.
    CHECK(!b.apply_delta(Side::Yes, 3000, -60000));

    // Empty snapshot clears all levels and keeps has_book == true.
    CHECK(b.apply_snapshot({}, {}));
    CHECK(b.has_book());
    top = b.top_levels(10);
    CHECK(top.bids.empty() && top.asks.empty());

    // Duplicate ticks in snapshot rejected.
    const std::vector<Level> dup = {{4000, 10000}, {4000, 20000}};
    CHECK(!b.apply_snapshot(dup, {}));
    CHECK(!b.has_book());
}

void test_fuzz_equivalence_all_three_books() {
    using namespace replay;
    FlatArrayBook flat;
    CompactCentBook compact;
    MapOrderBook map_b;
    std::mt19937_64 rng(42);

    CHECK(flat.apply_snapshot({}, {}));
    CHECK(compact.apply_snapshot({}, {}));
    CHECK(map_b.apply_snapshot({}, {}));

    // Mix of whole-cent ticks and sub-cent ticks.
    std::vector<PriceTick> ticks;
    for (int c = 1; c <= 99; ++c) ticks.push_back(static_cast<PriceTick>(c * 100));
    ticks.push_back(4025);
    ticks.push_back(4075);
    ticks.push_back(5550);
    ticks.push_back(9999);

    for (int step = 0; step < 20'000; ++step) {
        const Side side = (rng() & 1) ? Side::Yes : Side::No;
        const PriceTick tk = ticks[rng() % ticks.size()];
        const Qty dq = static_cast<Qty>((static_cast<int>(rng() % 21) - 10) * 2500);
        const bool ok_f = flat.apply_delta(side, tk, dq);
        const bool ok_c = compact.apply_delta(side, tk, dq);
        const bool ok_m = map_b.apply_delta(side, tk, dq);
        CHECK(ok_f == ok_m && ok_c == ok_m);
        if (step % 50 == 0) {
            const auto tf = flat.top_levels(10);
            const auto tc = compact.top_levels(10);
            const auto tm = map_b.top_levels(10);
            CHECK(tf == tm);
            CHECK(tc == tm);
        }
    }
}

void test_parser_and_sequence_gap_recovery() {
    using namespace replay;
    FrameParser parser;
    ReplayEngine<CompactCentBook> engine;
    std::vector<Level> arena;
    WireEvent ev;

    const std::vector<std::string> lines = {
        R"({"recv_ms":10000,"conn":1,"frame":{"type":"subscribed","id":1,"msg":{"channel":"orderbook_delta","sid":7}}})",
        R"({"recv_ms":10010,"conn":1,"frame":{"type":"orderbook_snapshot","sid":7,"seq":1,"msg":{"market_ticker":"MKT-A","yes_dollars_fp":[["0.4000","10.00"]],"no_dollars_fp":[["0.5500","20.00"]]}}})",
        R"({"recv_ms":10020,"conn":1,"frame":{"type":"ok","sid":7,"seq":2,"id":2,"msg":{}}})",
        R"({"recv_ms":10030,"conn":1,"frame":{"type":"orderbook_delta","sid":7,"seq":3,"msg":{"market_ticker":"MKT-A","price_dollars":"0.4000","delta_fp":"5.25","side":"yes"}}})",
        // Gap 3 -> 5 must clear book.
        R"({"recv_ms":10040,"conn":1,"frame":{"type":"orderbook_delta","sid":7,"seq":5,"msg":{"market_ticker":"MKT-A","price_dollars":"0.4000","delta_fp":"1.00","side":"yes"}}})",
        R"({"recv_ms":10041,"conn":1,"event":"reset","reason":"gap"})",
        // Fresh conn=2 recovers.
        R"({"recv_ms":11000,"conn":2,"frame":{"type":"subscribed","id":3,"msg":{"channel":"orderbook_delta","sid":8}}})",
        R"({"recv_ms":11010,"conn":2,"frame":{"type":"orderbook_snapshot","sid":8,"seq":1,"msg":{"market_ticker":"MKT-A","yes_dollars_fp":[["0.4200","12.00"]],"no_dollars_fp":[["0.5400","15.00"]]}}})",
    };
    for (const auto& l : lines) {
        CHECK(parser.parse_line(l, ev, arena));
        engine.apply(ev, arena);
    }
    CHECK(engine.stats().gaps == 1);
    CHECK(engine.stats().resets == 1);
    CHECK(engine.stats().snapshots == 2);
    CHECK(engine.stats().deltas == 1);
    const auto top = engine.books()[0].top_levels(10);
    CHECK((top.bids == std::vector<Level>{{4200, 120000}}));
    CHECK((top.asks == std::vector<Level>{{4600, 150000}}));
}

void test_spsc_ring_buffer_multithreaded() {
    using namespace replay;
    SpscRingBuffer<std::uint64_t, 1024> rb;
    std::uint64_t x = 0;
    CHECK(!rb.try_pop(x));

    // Single-threaded fill to capacity & drain.
    for (std::uint64_t i = 0; i < 1024; ++i) CHECK(rb.try_push(i));
    CHECK(!rb.try_push(9999));
    for (std::uint64_t i = 0; i < 1024; ++i) {
        CHECK(rb.try_pop(x) && x == i);
    }
    CHECK(!rb.try_pop(x));

    // Multi-threaded 1,000,000-item FIFO stress test (exercises wrap-around under TSan).
    constexpr std::uint64_t kCount = 1'000'000;
    std::thread producer([&]() {
        for (std::uint64_t i = 1; i <= kCount; ++i) {
            while (!rb.try_push(i)) std::this_thread::yield();
        }
    });
    std::uint64_t sum = 0;
    for (std::uint64_t i = 1; i <= kCount; ++i) {
        std::uint64_t v = 0;
        while (!rb.try_pop(v)) std::this_thread::yield();
        CHECK(v == i);
        sum += v;
    }
    producer.join();
    CHECK(sum == kCount * (kCount + 1) / 2);
}

}  // namespace

int main() {
    test_fixed_point_parsing();
    test_book_invariants<replay::FlatArrayBook>();
    test_book_invariants<replay::CompactCentBook>();
    test_book_invariants<replay::MapOrderBook>();
    test_fuzz_equivalence_all_three_books();
    test_parser_and_sequence_gap_recovery();
    test_spsc_ring_buffer_multithreaded();
    std::cout << "All C++20 order book, parser, fuzz, and SPSC tests PASSED.\n";
    return 0;
}
