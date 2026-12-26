#include "replay/engine.hpp"
#include "replay/parser.hpp"

#include <cstdint>
#include <iostream>
#include <limits>
#include <string>
#include <vector>

namespace {

template <typename BookT>
int run_replay(const std::string& input_path, const std::string& dump_path,
               std::size_t depth, std::int64_t max_recv_ms) {
    replay::GzLineReader reader(input_path);
    replay::FrameParser parser;
    replay::ReplayEngine<BookT> engine;
    std::vector<replay::Level> arena;
    arena.reserve(1 << 18);

    std::string line;
    replay::WireEvent ev;
    std::uint64_t parse_errors = 0;

    while (reader.next_line(line)) {
        if (line.empty()) continue;
        if (!parser.parse_line(line, ev, arena)) {
            ++parse_errors;
            continue;
        }
        if (ev.recv_ms > max_recv_ms) break;
        engine.apply(ev, arena);
    }

    const auto& st = engine.stats();
    std::cout << "Replayed " << input_path << "\n"
              << "  lines=" << st.lines
              << " markets=" << parser.tickers().size()
              << " snapshots=" << st.snapshots
              << " deltas=" << st.deltas
              << " gaps=" << st.gaps
              << " resets=" << st.resets
              << " subcent_deltas=" << st.subcent_deltas
              << " parse_errors=" << parse_errors << "\n";

    if (!dump_path.empty()) {
        engine.dump_json(dump_path, parser.tickers(), depth);
        std::cout << "Wrote top-" << depth << " books to " << dump_path << "\n";
    }
    return parse_errors == 0 && st.invalid_updates == 0 ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "Usage: kalshi_replay <frames.ndjson.gz> [--book flat|compact|map] "
                     "[--dump-out out.json] [--depth 10] [--max-recv-ms TS]\n";
        return 2;
    }
    std::string input = argv[1];
    std::string book_kind = "compact";
    std::string dump_out;
    std::size_t depth = 10;
    std::int64_t max_recv_ms = std::numeric_limits<std::int64_t>::max();

    for (int i = 2; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--book" && i + 1 < argc) book_kind = argv[++i];
        else if (arg == "--dump-out" && i + 1 < argc) dump_out = argv[++i];
        else if (arg == "--depth" && i + 1 < argc) depth = std::stoull(argv[++i]);
        else if (arg == "--max-recv-ms" && i + 1 < argc) max_recv_ms = std::stoll(argv[++i]);
        else {
            std::cerr << "Unknown or incomplete argument: " << arg << "\n";
            return 2;
        }
    }

    if (book_kind == "flat") return run_replay<replay::FlatArrayBook>(input, dump_out, depth, max_recv_ms);
    if (book_kind == "compact") return run_replay<replay::CompactCentBook>(input, dump_out, depth, max_recv_ms);
    if (book_kind == "map") return run_replay<replay::MapOrderBook>(input, dump_out, depth, max_recv_ms);
    std::cerr << "Unknown --book: " << book_kind << " (expected flat, compact, or map)\n";
    return 2;
}
