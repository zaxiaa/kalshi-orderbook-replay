# kalshi-orderbook-replay

A C++20 order book replay engine and latency benchmark for recorded Kalshi WebSocket `orderbook_snapshot` and `orderbook_delta` streams.

Built as a standalone systems companion to a prediction-market research pipeline, with zero third-party JSON dependencies (streaming `zlib` + custom recursive-descent NDJSON scanner + fixed-point `1e-4` arithmetic).

## Architecture

- **Fixed-point arithmetic ([`include/replay/types.hpp`](include/replay/types.hpp)):** Prices are represented as `uint16_t` ticks in `[0, 10000]` (`$0.0001` = 1 tick) and quantities as `int64_t` scaled by `10,000` (`1e-4` contracts), avoiding floating-point dust on fractional fills.
- **Three interchangeable order-book backends ([`include/replay/order_book.hpp`](include/replay/order_book.hpp)):**
  1. `MapOrderBook` — `std::map<PriceTick, Qty, std::greater<>>` baseline.
  2. `FlatArrayBook` — `10,001`-slot contiguous arrays per side (`162,536 B`/market) with 157-word `uint64_t` occupancy bitsets and C++20 `std::countl_zero` top-`k` extraction.
  3. `CompactCentBook` — Cache-compact hybrid (`1,704 B`/market): `101`-slot flat cent array + 128-bit bitset for the ~99.5% whole-cent quotes, plus an exact sorted sub-cent overflow vector for sub-cent ticks (`~7.4 MB` total for 4,323 concurrent markets, keeping the entire working set inside L3 cache).
- **Streaming parser & sequence validator ([`include/replay/parser.hpp`](include/replay/parser.hpp), [`include/replay/engine.hpp`](include/replay/engine.hpp)):** Streams `.ndjson.gz` via `zlib`, interns tickers to dense `uint32_t` IDs, enforces per-connection shared `seq` continuity (`seq == prev + 1`), clears books on sequence gaps or `reset` markers, and converts Kalshi `no` bids into `yes` asks (`1.0000 - p`).
- **Lock-free SPSC ring buffer ([`include/replay/spsc_ring_buffer.hpp`](include/replay/spsc_ring_buffer.hpp)):** Power-of-two bounded ring with `alignas(64)` cache-line padding, producer/consumer private cached indices, and `memory_order_acquire`/`release` synchronization.

## Correctness & Sanitizer Verification

Verified on a live recorded Kalshi WebSocket stream (`321,883` frames across `4,323` concurrent markets: `4,323` snapshots, `317,516` deltas including `1,718` sub-cent deltas, `0` parse errors):

- **Python `Decimal` reference parity (`tools/verify_parity.py`):** `4,323 / 4,323` markets matched bit-for-bit across `FlatArrayBook`, `CompactCentBook`, and `MapOrderBook`.
- **Live recorder SQLite snapshot parity (`books_ws.db`):** `1,085 / 1,085` flushed markets matched bit-for-bit (`0` mismatches).
- **Unit & fuzz tests (`tests/test_order_book.cpp`):** Fixed-point parsing, empty snapshots, negative-qty rejection, sequence gap recovery, 20,000-step randomized equivalence fuzzing across all 3 book implementations, and a 1,000,000-item concurrent SPSC FIFO stress test.
  - **ASan + UBSan** (`-fsanitize=address,undefined -Wall -Wextra -Wpedantic -Werror`): `PASS` (`0.41 s`).
  - **ThreadSanitizer** (`-fsanitize=thread`): `PASS` (`0.28 s`, zero data races).

## Measured Benchmarks

- **Hardware:** 4-core ARM Neoverse-N1 (`aarch64`, Oracle Cloud VM, Ubuntu 24.04)
- **Compiler:** `g++ 13.3.0`, `-O3 -march=native -DNDEBUG -std=c++20`
- **Dataset:** `321,883` live Kalshi WS frames (`13.04 MB` gzipped; `4,323` markets, `4,323` snapshots, `317,516` deltas, `1,718` sub-cent deltas)

### In-Memory Book Updates (`5 × 321,883 = 1,609,415` updates across `4,323` markets)

| Implementation | `sizeof(Book)` | Throughput | `p50` / update | `p99` / update | `p99.9` / update |
|---|---:|---:|---:|---:|---:|
| `MapOrderBook` (`std::map`) | `104 B` (+heap nodes) | `10.46 M msg/s` | `60 ns` | `877 ns` | `2,258 ns` |
| `FlatArrayBook` (`10,001` + bitset) | `162,536 B` (`702 MB` total) | `1.00 M msg/s` | `22 ns` | `49,826 ns` | `58,908 ns` |
| **`CompactCentBook` (`101` + sub-cent)** | **`1,704 B` (`7.4 MB` total)** | **`35.28 M msg/s`** | **`17 ns`** | **`217 ns`** | **`660 ns`** |

**Key memory-hierarchy takeaway:** Naive `10,001`-tick flat arrays are fast on hot updates (`22 ns` p50), but across `4,323` concurrent markets they consume `702 MB`, triggering page-fault / L3-thrash spikes (`49.8 µs` p99). Compacting the common `1¢` grid (`101` ticks + 128-bit bitset) with an exact sorted sub-cent overflow drops the footprint `95×` to `7.4 MB`, delivering **`3.4×` higher throughput and `4.0×` lower `p99` than `std::map`**.

### End-to-End Streaming (`gzip` decompress + JSON parse + `CompactCentBook` apply)

| Pipeline | Wall Time | Throughput | Notes |
|---|---:|---:|---|
| Python `Decimal` reference (`tools/verify_parity.py`) | `3.469 s` | `0.093 M msg/s` | Baseline |
| C++20 1-thread (`gzip + parse + apply`) | `0.534 s` | `0.60 M msg/s` | `6.5×` faster than Python |
| C++20 2-thread SPSC ring buffer | `0.532 s` | `0.61 M msg/s` | Bounded by Amdahl's Law (`gzip`+JSON = `98.3%` of time; book apply = `1.7%`) |

Because `CompactCentBook` finishes all `321,883` updates in `~9 ms` (`1.7%` of the `534 ms` streaming wall time), decoupling book application onto a second thread via `SpscRingBuffer` yields a negligible speedup when reading gzipped JSON — an honest demonstration of profiling before keeping concurrency complexity.

## Build & Run

```bash
# Ubuntu / WSL2 dependencies
sudo apt update && sudo apt install -y build-essential cmake ninja-build zlib1g-dev

# ASan + UBSan tests
cmake --preset asan && cmake --build --preset asan && ctest --preset asan

# ThreadSanitizer tests (disable ASLR on Linux 6.8+ if needed)
cmake --preset tsan && cmake --build --preset tsan
setarch $(uname -m) -R ctest --preset tsan

# Release build + sample parity + benchmark
cmake --preset release && cmake --build --preset release
./build/release/kalshi_replay fixtures/sample_frames.ndjson.gz --book compact --dump-out out.json
python3 tools/verify_parity.py --frames fixtures/sample_frames.ndjson.gz --compare out.json
./build/release/kalshi_bench fixtures/sample_frames.ndjson.gz --repeats 5
```

## License

Released under the [MIT License](LICENSE).
