#include "replay/engine.hpp"
#include "replay/parser.hpp"
#include "replay/spsc_ring_buffer.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchResult {
    std::string name;
    double elapsed_s{};
    double msgs_per_sec{};
    double p50_ns{};
    double p99_ns{};
    double p999_ns{};
    std::uint64_t checksum{};
};

double percentile(std::vector<std::uint64_t>& samples, double q) {
    if (samples.empty()) return 0.0;
    const std::size_t idx = static_cast<std::size_t>(q * static_cast<double>(samples.size() - 1));
    std::nth_element(samples.begin(), samples.begin() + static_cast<std::ptrdiff_t>(idx), samples.end());
    return static_cast<double>(samples[idx]);
}

// Measure pure in-memory book engine performance (all events pre-parsed).
// Times batches of kBatch updates to avoid steady_clock overhead distorting sub-50ns ops,
// and divides each batch duration by kBatch for per-update latency percentiles.
template <typename BookT>
BenchResult bench_book_engine(const std::string& label,
                              const std::vector<replay::WireEvent>& events,
                              const std::vector<replay::Level>& arena,
                              std::size_t num_markets,
                              int repeats) {
    constexpr std::size_t kBatch = 64;
    std::vector<std::uint64_t> batch_ns;
    batch_ns.reserve((events.size() / kBatch + 1) * static_cast<std::size_t>(repeats));

    std::uint64_t checksum = 0;
    const auto t_start = Clock::now();
    for (int r = 0; r < repeats; ++r) {
        replay::ReplayEngine<BookT> engine;
        engine.reserve_markets(num_markets);
        std::size_t i = 0;
        while (i < events.size()) {
            const std::size_t end = std::min(events.size(), i + kBatch);
            const auto b0 = Clock::now();
            for (; i < end; ++i) {
                engine.apply(events[i], arena);
            }
            const auto b1 = Clock::now();
            const auto ns = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(b1 - b0).count());
            batch_ns.push_back(ns / static_cast<std::uint64_t>(kBatch));
        }
        // Prevent dead-code elimination by folding best bids/asks into a checksum.
        for (const auto& bk : engine.books()) {
            if (!bk.has_book()) continue;
            const auto top = bk.top_levels(1);
            if (!top.bids.empty()) checksum += static_cast<std::uint64_t>(top.bids[0].price_tick);
            if (!top.asks.empty()) checksum += static_cast<std::uint64_t>(top.asks[0].price_tick);
        }
    }
    const auto t_end = Clock::now();
    const double secs = std::chrono::duration<double>(t_end - t_start).count();
    const double total_msgs = static_cast<double>(events.size()) * repeats;

    BenchResult res;
    res.name = label;
    res.elapsed_s = secs;
    res.msgs_per_sec = total_msgs / secs;
    res.p50_ns = percentile(batch_ns, 0.50);
    res.p99_ns = percentile(batch_ns, 0.99);
    res.p999_ns = percentile(batch_ns, 0.999);
    res.checksum = checksum;
    return res;
}

// End-to-end streaming benchmark: single-threaded gzip+parse+apply.
template <typename BookT>
BenchResult bench_streaming_single(const std::string& label, const std::string& path) {
    const auto t0 = Clock::now();
    replay::GzLineReader reader(path);
    replay::FrameParser parser;
    replay::ReplayEngine<BookT> engine;
    std::vector<replay::Level> arena;
    arena.reserve(1 << 18);
    std::string line;
    replay::WireEvent ev;
    std::uint64_t count = 0;
    while (reader.next_line(line)) {
        if (line.empty()) continue;
        if (parser.parse_line(line, ev, arena)) {
            engine.apply(ev, arena);
            ++count;
        }
    }
    const auto t1 = Clock::now();
    std::uint64_t checksum = 0;
    for (const auto& bk : engine.books()) {
        if (!bk.has_book()) continue;
        const auto top = bk.top_levels(1);
        if (!top.bids.empty()) checksum += static_cast<std::uint64_t>(top.bids[0].price_tick);
    }
    const double secs = std::chrono::duration<double>(t1 - t0).count();
    return BenchResult{label, secs, static_cast<double>(count) / secs, 0.0, 0.0, 0.0, checksum};
}

// End-to-end streaming benchmark: 2-thread SPSC pipeline
// (Thread 1: gzip decompress + JSON parse -> SpscRingBuffer -> Thread 2: book engine).
// Snapshot levels are transferred in immutable blocks pointed to by raw pointer so
// zero mutexes are touched on the hot path.
struct QueuedMsg {
    replay::WireEvent ev{};
    const replay::Level* yes_ptr{nullptr};
    const replay::Level* no_ptr{nullptr};
    bool is_eof{false};
};

template <typename BookT>
BenchResult bench_streaming_spsc(const std::string& label, const std::string& path) {
    replay::SpscRingBuffer<QueuedMsg, 65536> ring;
    std::uint64_t checksum = 0;
    std::uint64_t total_count = 0;
    std::vector<std::vector<replay::Level>> snap_chunks;  // Stable addresses for snapshot spans.

    const auto t0 = Clock::now();

    std::thread consumer([&]() {
        replay::ReplayEngine<BookT> engine;
        std::vector<replay::Level> local_arena;
        QueuedMsg q;
        while (true) {
            while (!ring.try_pop(q)) {
                std::this_thread::yield();
            }
            if (q.is_eof) break;
            if (q.ev.kind == replay::EventKind::Snapshot) {
                local_arena.clear();
                q.ev.yes_offset = 0;
                if (q.ev.yes_count > 0) {
                    local_arena.insert(local_arena.end(), q.yes_ptr, q.yes_ptr + q.ev.yes_count);
                }
                q.ev.no_offset = static_cast<std::uint32_t>(local_arena.size());
                if (q.ev.no_count > 0) {
                    local_arena.insert(local_arena.end(), q.no_ptr, q.no_ptr + q.ev.no_count);
                }
                engine.apply(q.ev, local_arena);
            } else {
                engine.apply(q.ev, local_arena);
            }
            ++total_count;
        }
        for (const auto& bk : engine.books()) {
            if (!bk.has_book()) continue;
            const auto top = bk.top_levels(1);
            if (!top.bids.empty()) checksum += static_cast<std::uint64_t>(top.bids[0].price_tick);
        }
    });

    // Producer thread: stream gzip + parse JSON -> push POD QueuedMsg into lock-free ring.
    {
        replay::GzLineReader reader(path);
        replay::FrameParser parser;
        std::string line;
        std::vector<replay::Level> tmp_arena;
        tmp_arena.reserve(4096);
        QueuedMsg q;
        while (reader.next_line(line)) {
            if (line.empty()) continue;
            tmp_arena.clear();
            if (!parser.parse_line(line, q.ev, tmp_arena)) continue;
            q.is_eof = false;
            q.yes_ptr = nullptr;
            q.no_ptr = nullptr;
            if (q.ev.kind == replay::EventKind::Snapshot && !tmp_arena.empty()) {
                snap_chunks.push_back(tmp_arena);
                const auto& owned = snap_chunks.back();
                q.yes_ptr = owned.data() + q.ev.yes_offset;
                q.no_ptr = owned.data() + q.ev.no_offset;
            }
            while (!ring.try_push(q)) {
                std::this_thread::yield();
            }
        }
        QueuedMsg eof_msg;
        eof_msg.is_eof = true;
        while (!ring.try_push(eof_msg)) {
            std::this_thread::yield();
        }
    }

    consumer.join();
    const auto t1 = Clock::now();
    const double secs = std::chrono::duration<double>(t1 - t0).count();
    return BenchResult{label, secs, static_cast<double>(total_count) / secs, 0.0, 0.0, 0.0, checksum};
}

void print_row(const BenchResult& r) {
    std::cout << std::left << std::setw(34) << r.name
              << " | " << std::right << std::fixed << std::setprecision(3) << std::setw(7) << r.elapsed_s << " s"
              << " | " << std::setprecision(2) << std::setw(8) << (r.msgs_per_sec / 1e6) << " M msg/s";
    if (r.p50_ns > 0.0) {
        std::cout << " | p50=" << std::setprecision(0) << std::setw(4) << r.p50_ns << "ns"
                  << " p99=" << std::setw(5) << r.p99_ns << "ns"
                  << " p99.9=" << std::setw(6) << r.p999_ns << "ns";
    }
    std::cout << " | chk=" << r.checksum << "\n";
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "Usage: kalshi_bench <frames.ndjson.gz> [--repeats 5]\n";
        return 2;
    }
    const std::string path = argv[1];
    int repeats = 5;
    for (int i = 2; i < argc; ++i) {
        if (std::string(argv[i]) == "--repeats" && i + 1 < argc) repeats = std::stoi(argv[++i]);
    }

    // 1. Preload & parse entire recording once for pure book-engine microbenchmark.
    std::vector<replay::WireEvent> events;
    std::vector<replay::Level> arena;
    events.reserve(500'000);
    arena.reserve(500'000);
    replay::FrameParser parser;
    std::uint64_t snapshots = 0, deltas = 0, subcent = 0;

    {
        replay::GzLineReader reader(path);
        std::string line;
        replay::WireEvent ev;
        while (reader.next_line(line)) {
            if (line.empty()) continue;
            if (parser.parse_line(line, ev, arena)) {
                if (ev.kind == replay::EventKind::Snapshot) ++snapshots;
                else if (ev.kind == replay::EventKind::Delta) {
                    ++deltas;
                    if (ev.price_tick % 100 != 0) ++subcent;
                }
                events.push_back(ev);
            }
        }
    }

    std::cout << "=== Kalshi Order Book Replay Benchmark ===\n"
              << "Dataset: " << path << "\n"
              << "Events: " << events.size()
              << " (markets=" << parser.tickers().size()
              << ", snapshots=" << snapshots
              << ", deltas=" << deltas
              << ", subcent_deltas=" << subcent << ")\n"
              << "Book sizes (sizeof): FlatArrayBook=" << sizeof(replay::FlatArrayBook) << " B"
              << ", CompactCentBook=" << sizeof(replay::CompactCentBook) << " B"
              << ", MapOrderBook=" << sizeof(replay::MapOrderBook) << " B (excl. heap nodes)\n\n";

    std::cout << "--- In-Memory Book Update Benchmark (repeats=" << repeats << ") ---\n";
    const auto r_map = bench_book_engine<replay::MapOrderBook>("MapOrderBook (std::map)", events, arena, parser.tickers().size(), repeats);
    const auto r_flat = bench_book_engine<replay::FlatArrayBook>("FlatArrayBook (10001+bitset)", events, arena, parser.tickers().size(), repeats);
    const auto r_compact = bench_book_engine<replay::CompactCentBook>("CompactCentBook (101+subcent)", events, arena, parser.tickers().size(), repeats);
    print_row(r_map);
    print_row(r_flat);
    print_row(r_compact);

    if (r_map.checksum != r_flat.checksum || r_map.checksum != r_compact.checksum) {
        std::cerr << "ERROR: Book checksum mismatch across implementations!\n";
        return 1;
    }

    std::cout << "\n--- End-to-End Streaming (gzip + JSON parse + CompactCentBook) ---\n";
    const auto r_1t = bench_streaming_single<replay::CompactCentBook>("1-thread (gzip+parse+apply)", path);
    const auto r_2t = bench_streaming_spsc<replay::CompactCentBook>("2-thread SPSC ring buffer", path);
    print_row(r_1t);
    print_row(r_2t);
    if (r_1t.checksum != r_2t.checksum) {
        std::cerr << "ERROR: 1-thread vs 2-thread SPSC checksum mismatch!\n";
        return 1;
    }
    return 0;
}
