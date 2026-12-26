# Z-CPY

**A hybrid C++/Rust embeddable time-series storage engine built on one rule: data is written once and never copied again.**

Telemetry packets land in a memory-mapped, cache-aligned buffer on the C++ side, are validated in place by a Rust ingestion layer through a zero-copy FFI boundary, and are persisted by the kernel from those same pages — one copy of the data, end to end, from ingest to disk.

```
                 ┌──────────────────── one shared buffer ───────────────────┐
  C++ writer ──▶ │  mmap'd slab (cache-aligned, file-backed: memtable.bin)  │ ──▶ disk
                 └──────────────────────────────────────────────────────────┘
                        ▲ pointer only (rust::Slice — 16 bytes)
                        │
                 Rust ingestion gate: monotonicity validation, in place
```

## Why

Time-series ingestion (market data, sensor telemetry, metrics) is dominated by two costs that conventional pipelines pay on every packet: **memory-bandwidth burned on copies** (network buffer → app buffer → language boundary → write queue → file: the same bytes moved 4–5×) and **allocator jitter** on the hot path. Z-CPY's architecture eliminates both: the ingest path performs zero copies and zero allocations per batch. At demo scale this is invisible; the point is an architecture that survives millions of packets/second without redesign.

## Architecture

| Layer | Language | Responsibility |
|---|---|---|
| **MemTable** | C++20 | Cache-line-aligned (64 B) slab, `mmap`-backed (`MAP_SHARED`) — writes land in the kernel page cache and *are* the file. Atomic slot claims (single-producer), startup recovery scan, `msync` flush control. Time-range queries via `std::lower_bound`/`std::upper_bound` — zero-copy reads into the mmap'd slab. |
| **Ingestion gate** | Rust 2021 | Validates batches in place through a borrowed slice — strictly monotonic timestamps, within and across batches (all-or-nothing accept). Per-stream high-water mark, keyed by `stream_id`, with `seed_last_ts` to restore it from recovered data on startup. |
| **Ingester** | C++20 | One per stream: owns the live MemTable, its `stream_id`, and its frozen segments. `flush()` freezes the live table and starts a new one in its own file. |
| **Segment** | C++20 | Read-only wrapper around a frozen MemTable: `query`, `committed_view`, `size`, and no `emplace`. |
| **LockFreeQueue** | C++20 | Fixed-capacity ring buffer between a stream's producer and its single writer thread. |
| **FFI bridge** | [cxx](https://cxx.rs) | `TelemetryPacket` (16 B, trivially copyable) shared by layout between both languages. Batches cross as `rust::Slice` — a pointer + length, never a copy. |
| **Build** | CMake + [Corrosion](https://github.com/corrosion-rs/corrosion) | Single `cmake --build` drives Cargo, generates the cxx bridge, and links the Rust staticlib into the C++ executable. |

### Durability model

Writes are durable via the mmap'd file: `emplace` dirties page-cache pages; the kernel flushes them lazily, `MemTable::flush()` requests it explicitly (`MS_ASYNC`), and the destructor guarantees it (`MS_SYNC`). On startup, the committed packet count is recovered by scanning for the first zero timestamp (sound because `ftruncate` zero-fills and no valid packet has timestamp 0), and the validation gate is re-seeded from the recovered tail — a restarted engine rejects batches that would overlap data already on disk.

Writes are also appended to a per-stream log, `wal_<stream_id>.bin`, before acknowledgement — same raw bytes, sequential append, cheapest possible disk write — and fsynced before returning. On startup, torn-tail detection checks `file_size % 16 != 0` and truncates any partial packet left by a crash. If the memtable is missing or has fewer packets than the WAL, the missing packets are replayed back into the memtable before normal operation resumes.

### Flush and segments

When a table reaches 80% of capacity, `nearFull()` returns true and the stream's writer thread calls `Ingester::flush()` to freeze it. The flush only happens after a successful `ingest()`, so every frozen packet is already in the log. The table moves into a read-only `Segment` and a new, empty table opens in the next numbered file:

```
ticks.bin      frozen segment
ticks.bin.1    frozen segment
ticks.bin.2    live table
```

Each table needs its own file because the file *is* the table: reopening the same one would recover the frozen packets and let new writes change them. No packets are copied during a flush.

**Current limits:** the flush check lives in the caller's writer loop rather than inside `Ingester`, queries only search the live table, and segment files are not rediscovered after a restart (the file counter starts again at 0).

### Deliberate design decisions

- **Fixed-size pre-allocated file** — no remapping on the hot path (`mremap` is Linux-only anyway); overflow is an explicit, tested failure.
- **The memory image is the file format** — no serialization, no parsing on recovery. Trades schema evolution and cross-architecture portability for a zero-cost write path; the same trade kdb+, LMDB, and Arrow IPC make.
- **Single-producer by contract** — slot claims and the validation gate assume one ingesting thread; documented rather than locked. The known TOCTOU (`load → validate → store` on the gate) is impossible under the contract; `compare_exchange` is the escape hatch if it ever changes.
- **All-or-nothing batch acceptance** — a batch with any ordering violation is rejected whole, leaving no trace. Out-of-order telemetry signals an upstream fault; silently reordering would mask it.

## Build & run

Requires Linux or macOS (on Windows, use WSL), CMake ≥ 3.25, a C++20 compiler, and a Rust stable toolchain. The storage layer uses POSIX `mmap`, so it does not build natively on Windows. Corrosion is fetched at configure time.

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j4
./build/zcpy_engine
```

The binary is self-testing: it ingests a batch, sends two deliberately invalid batches (internally out-of-order; stale versus the high-water mark), runs three streams concurrently with tables that flush zero, one, and many times, flushes a table by hand, and stress-tests the queue. It exits non-zero if the gate accepts a bad batch, a stream loses or duplicates packets, a table is not empty after a flush, or the queue returns a wrong packet. Output from a clean run (abridged):

```
[C++] Recovered 0 packets
[C++] ingest_packets   → 8 packets accepted
[Rust] ERROR: non-monotonic timestamp 1500000000 < 2000000000
[C++] out-of-order batch → 0 accepted (expect 0)
[C++] stale batch        → 0 accepted (expect 0)
[C++] Stream A committed: 1000 packets
[C++] Stream B committed: 1000 packets
[C++] Stream C committed: 1000 packets
[C++] Stream Flush Test committed: 0 packets
[C++] Stream Flush Test committed: 0 packets
```

`memtable.bin` is the storage file; inspect it with `xxd memtable.bin` (16 bytes per packet: little-endian `u64` nanosecond timestamp + IEEE 754 `f64` value).

The flush test expects no leftover files, so clear them before each run:

```bash
rm -f *.bin *.bin.*
```

Without this, a second run still recovers and appends to the earlier data, but then stops with `FAIL: flush test setup`.

## Repository layout

```
├── CMakeLists.txt          build orchestrator: Corrosion + cxxbridge + C++ exe
├── Cargo.toml / build.rs   Rust staticlib crate; cxx bridge generation
├── include/zcpy/
│   ├── memtable.hpp        MemTable interface (cache-aligned, single-producer)
│   ├── ingester.hpp        per-stream handle: live table + frozen segments
│   ├── segment.hpp         read-only view of a frozen table
│   └── queue.hpp           LockFreeQueue ring buffer
├── bench/
│   └── bench_ingest.cpp    write, read, and durable-ingest benchmarks
└── src/
    ├── lib.rs              #[cxx::bridge]: shared struct + FFI surface; gate state
    ├── ingestion.rs        batch validation logic (pure, testable)
    ├── wal.rs              per-stream log: append, torn-tail repair, replay
    └── cpp/
        ├── memtable.cpp    mmap lifecycle, recovery scan, emplace, flush
        ├── ingester.cpp    ingest and freeze-and-swap flush
        ├── segment.cpp     delegates reads to the frozen table
        ├── queue.cpp       push / pop
        └── main.cpp        demo + self-tests (exit 1 on failure)
```

## Roadmap

- [x] Hybrid build: CMake + Corrosion + cxx, zero-copy FFI proof
- [x] mmap-backed MemTable with startup recovery and explicit flush
- [x] Monotonic-timestamp ingestion gate, persistent across restarts
- [x] **Write-ahead log** — append-before-acknowledge with fsync; torn-tail detection and repair on startup; crash replay rebuilds memtable from WAL when memtable is missing or incomplete
- [x] High-water-mark flush signal — `nearFull()` detects 80% threshold; `Ingester::flush()` freezes the current `MemTable` into an immutable `Segment` and swaps in a fresh one
- [x] Read path: binary-searched time-range scans over the mmap (zero-copy reads)
- [x] Read-path benchmark: `MemTable::query` — 81.1 ns mean, 125 ns p99 over 5M packets
- [x] Write-path benchmark (Google Benchmark, C++): `MemTable::emplace` — 29.3 ns mean, 42 ns p99
- [x] Full-path benchmark: `emplace` + `ingest_packets` (FFI + validation + WAL fsync) — 128 µs mean, 6.07 ms p99
- [x] Cached the WAL file handle across calls instead of reopening every append — cut p99 8x (48.0 ms → 6.07 ms)
- [x] Group commit proven: batching 100 packets/call cuts effective per-packet p99 ~100x (6.04 ms → 60.5 µs) — `wal::append` already batches, just never benchmarked with a realistic batch size before
- [x] Multi-stream proof: `MemTable` takes a filename, multiple independent instances via `unique_ptr` (C++-level isolation only)
- [x] Per-stream `LAST_TS` gate — `ingest_packets`/`seed_last_ts` take a `stream_id: u32`, gate is a `HashMap<u32, u64>` keyed by stream
- [x] Per-stream WAL — `append`/`torn_tail_detection`/`replay` take a `stream_id: u32`, each stream gets its own `wal_<id>.bin`
- [x] Multi-stream end-to-end proof — two live streams (AMD, NVDA), each fully validated and WAL'd independently through `ingest_packets`
- [x] Stateful `Ingester` handle — bundles `MemTable` + `stream_id` into one object; `emplace`/`ingest()` never expose a raw `stream_id` to callers
- [x] Found a real data race under concurrency (ThreadSanitizer-verified, `ZCPY_ENABLE_TSAN` CMake option) — `Ingester::ingest()`'s unsynchronized counter causes a stuck-loop bug under concurrent callers
- [x] `LockFreeQueue` scaffolded — fixed-capacity producer-side `push` via atomic `fetch_add`, no wraparound/consumer yet (stage 1 of the single-writer plan)
- [x] Dedicated writer thread draining the queue — the only caller of `Ingester::emplace`/`ingest()`, guaranteeing order without locks (stage 2)
- [x] Multi-stream concurrency proof: three independent producer/writer/stream pipelines, 1000/1000/1000 packets committed, zero rejections
- [x] Ring-buffer wraparound (stage 3) — power-of-2 bitmask indexing, `release`/`acquire`-paired `tail_`, proven under real backpressure: 1000 packets through a 256-capacity queue, zero drops
- [x] `MemTable`/`Ingester::nearFull()` — detects 80%-capacity threshold, first piece of the high-water-mark flush signal
- [x] `Ingester::table_` → `std::unique_ptr<MemTable>` — prerequisite for runtime swap; `Segment` class introduced as a dedicated read-only type (only `query`/`committed_view`/`size` — no `emplace`)
- [x] `flush()` gives each table its own file — the new table no longer reopens the frozen segment's file; covered by a two-flush self-test
- [x] `flush()` wired into the writer loops — each stream freezes its own table when nearly full; `total_committed()` counts frozen and live packets to prove none are lost
- [ ] Extend `query()` across all segments (frozen + live)
- [ ] Segment-aware restart: rediscover segment files, resume the file counter, and align WAL replay with them
- [ ] Compaction: merge old segments into fewer, larger ones

## Progress log

Development history with rationale: [PROGRESS.md](PROGRESS.md)

## License

[MIT + No Capture (MITNC-1.1)](LICENSE): MIT-style rights to use, modify, distribute, and sell, except for AI labs that meet the exclusion criteria in Section 2. This is a source-available license, not an OSI-approved open-source one.
