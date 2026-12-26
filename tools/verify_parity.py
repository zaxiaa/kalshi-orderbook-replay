#!/usr/bin/env python3
"""Python reference order-book replayer & C++ parity checker for kalshi-orderbook-replay.

Usage:
    # Build synthetic sample fixture + expected JSON:
    python3 tools/verify_parity.py --make-sample fixtures/sample_frames.ndjson.gz fixtures/expected_books.json

    # Recompute exact Decimal top-10 books from any recorded frames_*.ndjson.gz:
    python3 tools/verify_parity.py --frames fixtures/sample_frames.ndjson.gz --out /tmp/ref.json

    # Compare C++ output JSON against exact Python Decimal reference:
    python3 tools/verify_parity.py --frames fixtures/sample_frames.ndjson.gz --compare build/release/out.json
"""
from __future__ import annotations

import argparse
import gzip
import json
import sys
from decimal import Decimal
from pathlib import Path


def parse_price(value, dollars: bool) -> float:
    d = Decimal(str(value)) / (Decimal(1) if dollars else Decimal(100))
    if not (Decimal(0) <= d <= Decimal(1)):
        raise ValueError(f"price out of range: {value}")
    return float(d)


def parse_snapshot_side(msg: dict, side: str) -> dict[float, Decimal]:
    for field, dollars in ((side + "_dollars_fp", True), (side + "_dollars", True), (side, False)):
        if field in msg:
            out: dict[float, Decimal] = {}
            for p_raw, q_raw in msg[field] or []:
                p = parse_price(p_raw, dollars)
                q = Decimal(str(q_raw))
                if q < 0 or p in out:
                    raise ValueError(f"invalid snapshot level: {(p_raw, q_raw)}")
                if q:
                    out[p] = q
            return out
    return {}


def replay_frames(path: Path, depth: int = 10) -> dict:
    """Replay recorded raw NDJSON.GZ frames using exact Decimal arithmetic."""
    books: dict[str, tuple[dict[float, Decimal], dict[float, Decimal]]] = {}
    stats = dict(lines=0, snapshots=0, deltas=0, gaps=0, resets=0)
    cur_conn = None
    cur_sid = None
    cur_seq = None

    opener = gzip.open if str(path).endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            stats["lines"] += 1
            rec = json.loads(line)
            conn = rec.get("conn")
            if conn != cur_conn:
                books.clear()
                cur_conn = conn
                cur_sid = None
                cur_seq = None
            if rec.get("event") == "reset":
                books.clear()
                cur_sid = None
                cur_seq = None
                stats["resets"] += 1
                continue
            frame = rec.get("frame")
            if not isinstance(frame, dict):
                continue
            kind = frame.get("type")
            msg = frame.get("msg") or {}
            if kind == "subscribed" and msg.get("channel") == "orderbook_delta":
                cur_sid = msg["sid"]
                cur_seq = None
                continue
            sid = frame.get("sid", msg.get("sid"))
            if sid == cur_sid and cur_sid is not None and "seq" in frame:
                seq = frame["seq"]
                if cur_seq is not None and seq != cur_seq + 1:
                    stats["gaps"] += 1
                    books.clear()
                    cur_seq = None
                    continue
                cur_seq = seq
            if kind == "orderbook_snapshot":
                ticker = msg["market_ticker"]
                books[ticker] = (parse_snapshot_side(msg, "yes"), parse_snapshot_side(msg, "no"))
                stats["snapshots"] += 1
            elif kind == "orderbook_delta":
                ticker = msg["market_ticker"]
                if ticker not in books:
                    continue
                yes_b, no_b = books[ticker]
                side_b = yes_b if msg["side"] == "yes" else no_b
                p = parse_price(msg["price_dollars"], True) if "price_dollars" in msg else parse_price(msg["price"], False)
                delta = Decimal(str(msg["delta_fp"] if "delta_fp" in msg else msg["delta"]))
                q = side_b.get(p, Decimal(0)) + delta
                if q < 0:
                    raise ValueError(f"negative qty on {ticker} {p}: {q}")
                if q:
                    side_b[p] = q
                else:
                    side_b.pop(p, None)
                stats["deltas"] += 1

    final_books = {}
    for ticker in sorted(books):
        yes_b, no_b = books[ticker]
        bids = sorted([[p, float(q)] for p, q in yes_b.items()], key=lambda x: -x[0])[:depth]
        asks = sorted([[round(1.0 - p, 4), float(q)] for p, q in no_b.items()], key=lambda x: x[0])[:depth]
        final_books[ticker] = {"bids": bids, "asks": asks}
    return {"stats": stats, "books": final_books}


def make_sample(frames_path: Path, expected_path: Path) -> None:
    """Create a small, deterministic synthetic Kalshi WS fixture exercising every edge case."""
    records = [
        {"recv_ms": 1798276500000, "conn": 1, "frame": {"type": "subscribed", "id": 1, "msg": {"channel": "orderbook_delta", "sid": 7}}},
        {"recv_ms": 1798276500010, "conn": 1, "frame": {"type": "orderbook_snapshot", "sid": 7, "seq": 1, "msg": {
            "market_ticker": "KXTEST-A",
            "yes_dollars_fp": [["0.4000", "10.25"], ["0.3000", "5.00"]],
            "no_dollars_fp": [["0.5500", "20.50"], ["0.5000", "8.00"]],
        }}},
        {"recv_ms": 1798276500020, "conn": 1, "frame": {"type": "ok", "sid": 7, "seq": 2, "id": 2, "msg": {}}},
        {"recv_ms": 1798276500030, "conn": 1, "frame": {"type": "orderbook_delta", "sid": 7, "seq": 3, "msg": {
            "market_ticker": "KXTEST-A", "price_dollars": "0.4000", "delta_fp": "-10.25", "side": "yes",
        }}},
        {"recv_ms": 1798276500040, "conn": 1, "frame": {"type": "orderbook_delta", "sid": 7, "seq": 4, "msg": {
            "market_ticker": "KXTEST-A", "price_dollars": "0.4100", "delta_fp": "0.10", "side": "yes",
        }}},
        {"recv_ms": 1798276500050, "conn": 1, "frame": {"type": "orderbook_delta", "sid": 7, "seq": 5, "msg": {
            "market_ticker": "KXTEST-A", "price_dollars": "0.4100", "delta_fp": "0.20", "side": "yes",
        }}},
        # Sequence gap (5 -> 7) + reset marker, followed by fresh conn=2 snapshot + delta.
        {"recv_ms": 1798276500060, "conn": 1, "frame": {"type": "orderbook_delta", "sid": 7, "seq": 7, "msg": {
            "market_ticker": "KXTEST-A", "price_dollars": "0.4100", "delta_fp": "1.00", "side": "yes",
        }}},
        {"recv_ms": 1798276500061, "conn": 1, "event": "reset", "reason": "gap"},
        {"recv_ms": 1798276501000, "conn": 2, "frame": {"type": "subscribed", "id": 3, "msg": {"channel": "orderbook_delta", "sid": 8}}},
        {"recv_ms": 1798276501010, "conn": 2, "frame": {"type": "orderbook_snapshot", "sid": 8, "seq": 1, "msg": {
            "market_ticker": "KXTEST-A",
            "yes_dollars_fp": [["0.4200", "12.00"], ["0.3500", "4.50"]],
            "no_dollars_fp": [["0.5400", "15.00"]],
        }}},
        {"recv_ms": 1798276501020, "conn": 2, "frame": {"type": "orderbook_delta", "sid": 8, "seq": 2, "msg": {
            "market_ticker": "KXTEST-A", "price_dollars": "0.5400", "delta_fp": "-5.00", "side": "no",
        }}},
        {"recv_ms": 1798276501030, "conn": 2, "frame": {"type": "orderbook_delta", "sid": 8, "seq": 3, "msg": {
            "market_ticker": "KXTEST-A", "price_dollars": "0.5600", "delta_fp": "3.25", "side": "no",
        }}},
    ]
    frames_path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(frames_path, "wt", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r, separators=(",", ":")) + "\n")
    expected = replay_frames(frames_path)
    expected_path.write_text(json.dumps(expected, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {frames_path} ({len(records)} records) and {expected_path}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--make-sample", nargs=2, metavar=("FRAMES_GZ", "EXPECTED_JSON"))
    ap.add_argument("--frames", type=Path)
    ap.add_argument("--depth", type=int, default=10)
    ap.add_argument("--out", type=Path)
    ap.add_argument("--compare", type=Path)
    args = ap.parse_args()

    if args.make_sample:
        make_sample(Path(args.make_sample[0]), Path(args.make_sample[1]))
        return 0
    if not args.frames:
        ap.error("provide --frames or --make-sample")
    ref = replay_frames(args.frames, depth=args.depth)
    if args.out:
        args.out.write_text(json.dumps(ref, indent=2) + "\n", encoding="utf-8")
    if args.compare:
        got = json.loads(args.compare.read_text(encoding="utf-8"))
        got_books = got.get("books", got)
        if got_books != ref["books"]:
            print("MISMATCH between C++ output and Python reference!", file=sys.stderr)
            for k in sorted(set(got_books) | set(ref["books"])):
                if got_books.get(k) != ref["books"].get(k):
                    print(f"  {k}:\n    expected={ref['books'].get(k)}\n    got     ={got_books.get(k)}", file=sys.stderr)
            return 1
        print(f"PARITY PASS: {len(ref['books'])} books matched exactly ({ref['stats']})")
    else:
        print(json.dumps(ref, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
