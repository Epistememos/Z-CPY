# Progress Log

Working sessions on Z-CPY, with what was built, what broke, and what was learned.
Newest first.

---

## 2026-12-26 — Streams now flush themselves

**Built:** each writer thread freezes its table when it is nearly full and carries on in a new one. It stays on the writer thread, as decided in August, so no new locking was needed.

**What went wrong:**
- **It looked done before it had ever run.** The first version passed every test, but the tables were far too big to fill up, so nothing had flushed. The streams now use different table sizes to cover no flush, one flush, and many.
- **Flushing looked like losing data.** `committed()` only counts the live table, so the number dropped after a flush even though every packet was safe. Added `total_committed()`, which counts the frozen segments too, and the program now fails if a stream's total is wrong.

**Design decisions:**
- Flush only after a successful `ingest()`. Otherwise packets that never reached the log would be frozen and never retried.
- Work the total out from the segments instead of keeping a separate counter. A second number describing the same data can drift from it, which is what went wrong in `flush()` earlier.

**Lesson:** a passing test means little if the new code never ran. Check that it was actually exercised.

**Next:** `query()` across segments. Flushed packets are safe and counted, but still can't be searched.

---

## 2026-12-26 — LockFreeQueue: announced packets before they were written

**What went wrong:** `push()` moved `head_` forward first, then checked for space and wrote the packet. But moving `head_` is what tells the consumer a packet is ready, so the consumer could read a slot before it was filled. On a full queue it was worse: the consumer could take a packet that never existed before `push()` undid its claim, leaving `tail_` ahead of `head_` and the queue stuck forever.

**Why it went unnoticed:** the earlier test was too short to hit the bad timing reliably. The gap had been noted before, but written off as harmless with a single producer. It wasn't.

**Fix:** check for space, write the packet, and only then move `head_`, using `release` so the consumer never sees the new `head_` before the data. There is nothing left to undo. This relies on having one producer and one consumer, now stated in the header.

**Lesson:** publishing has to be the last step. And a concurrency test that passes only means something if it runs long enough to fail; the new one freezes on the old code.

**Next:** `query()` across frozen segments, so flushed packets can be read again.

---

## 2026-12-26 — flush() fixed: every table gets its own file

**Bug found:** `Ingester::flush()` created its "fresh" `MemTable` with the same `filename_` as the table it had just frozen. The data lives in the file, not in the C++ object, so the new table's recovery scan found the 8 old packets and started with `size_ = 8`. New writes would also have gone into the same file the frozen `Segment` was still reading, so the segment wasn't really immutable.

**Proved it first:** added a flush test to `main.cpp` (capacity 10, 8 packets, ingest, flush, expect 0 committed). Before the fix it printed `8` and exited 1.

**Fixed:** `Ingester` now has a `counter_`, incremented on each flush and appended to the filename (`flush_test.bin`, `flush_test.bin.1`, `flush_test.bin.2`). `filename_` itself never changes, so suffixes don't pile up.

**Verified:** the test now flushes twice, writing 8 new packets in between. Both flushes leave 0 committed and the program exits 0. Reading the files back shows packets 0–7 in the first, 8–15 in the second, and an empty third.

**Design decision:** a new file per table, not reusing the old one. Overwriting it would destroy acknowledged data and change the bytes under the frozen segment; copying the data out first would break the never-copied rule. Old files only become removable once compaction has merged them or retention has expired them.

**Bugs caught along the way:** the first version of the test called `ingest()` twice, so the checked call returned 0 because nothing new was left to send. The constructor definition also gained a `counter` parameter the header didn't have; replaced with a default member initializer, since callers shouldn't choose the starting number.

**Also:** first build and run on Linux (Ubuntu 24.04 under WSL). The README now says Linux or macOS is required, since `mmap` isn't available natively on Windows.

**Still open:** `counter_` lives only in memory. After a restart it goes back to 0, so old segments aren't found again and the next flush could reopen a file that already has data. For the same reason, the flush test needs `rm -f *.bin *.bin.*` before each run. `flush()` still isn't called from the writer loop, and `query()` still searches only the live table.

---

## 2026-09-17 — Segment class + Ingester::flush(): the flush action wired up

**Built:** three pieces of the flush action that have been on the roadmap since the `nearFull()` session.

**`Ingester::table_` → `std::unique_ptr<MemTable>`** — the necessary prerequisite. `MemTable` has deleted copy and move constructors, so a plain value member can never be reassigned once constructed. The `unique_ptr` can be, even though the object it points to still can't be copied or moved. All access sites updated (`.` → `->`), constructor initializer updated to `std::make_unique<MemTable>(...)`, `filename_` and `capacity_` added as private members so `flush()` can recreate the table without knowing the caller's construction arguments. Same pattern `amd_table`/`nvda_table` used before `Ingester` existed.

**`Segment` class** (`include/zcpy/segment.hpp`, `src/cpp/segment.cpp`) — a dedicated read-only type for frozen tables, consistent with the design decision made last session (structural guarantee over convention, same reasoning that justified `Ingester`). Exposes only `query`, `committed_view`, and `size` — no `emplace`. Wraps a `std::unique_ptr<MemTable>` taken by move at construction; all three methods delegate directly to it. Registered in both `zcpy_engine` and `zcpy_bench` CMake targets.

**`Ingester::flush()`** — moves `table_` into a new `Segment`, pushes it onto `segments_` (a `std::vector<Segment>`), swaps `table_` to a fresh `MemTable` via `make_unique`, and resets `ingested_count_` to 0. The `unique_ptr` move is load-bearing: `Segment`'s constructor takes ownership, so the old table is frozen the moment it enters the segment and the writer immediately has a clean table to work with.

**Bugs caught before shipping:** `ingested_count_` misspelled as `ingester_count_` (would have compiled as a new undeclared variable in some contexts, or errored — either way a silent correctness bug); `std::string& filename_` as a reference member (would have dangled — the string passed to the constructor doesn't outlive it; changed to a plain value `std::string filename_`); `unique_ptr` copy attempt in `flush()` (`segments_.push_back(segment)` after constructing from a moved-from pointer — fixed with `std::move` at both the `Segment` construction and the `push_back`).

**Still open:** `flush()` exists but nothing calls it yet — the writer loop in `main.cpp` needs a `nearFull()` check after each `ingest()` call. And `query()` currently searches only the live `MemTable`; once frozen segments accumulate, queries need to fan out across all of them.

---

## 2026-08-17 — Compaction design decisions, no code yet

**Decided, not yet built:** two real design questions for the flush action (piece 2 of the compaction work), settled before writing anything.

**Flush runs on the existing single-writer thread, not a new background thread.** The whole point of the `LockFreeQueue`/single-writer arc was guaranteeing only one thread ever touches a stream's `MemTable`. A separate flush thread would need to read `storage_` while the writer thread might still be calling `emplace()`, reopening the exact concurrent-access problem already solved. Checking `nearFull()` inside the writer's existing loop (e.g., right after `ingest()`) keeps that guarantee for free.

**`Ingester::table_` needs to become `std::unique_ptr<MemTable>`, not a plain value member.** `MemTable` has deleted copy *and* move constructors — `table_` as a plain value can never be reassigned to a new instance once constructed. Swapping in a fresh `MemTable` when the old one flushes requires a `unique_ptr` (same pattern `amd_table`/`nvda_table` used before `Ingester` existed) — the pointer can be reassigned even though the object it points to still can't be copied or moved.

**Still open:** whether a frozen segment gets its own dedicated read-only type (a `Segment` class exposing only `query`/`committed_view`/`size`, no `emplace` — structural guarantee, same reasoning that justified building `Ingester` in the first place) or just reuses `MemTable` by convention ("don't call emplace on this one anymore" — a promise, not a guarantee). Leaning toward the dedicated type for consistency with `Ingester`'s own precedent, not yet decided.

## 2026-08-15 — MemTable::nearFull(): the entry point into compaction

**Built:** `MemTable::nearFull()` — the first piece of the "high-water-mark flush signal" item, the oldest, biggest, least-defined item left on the roadmap (background compaction). Reports `true` once `size_` crosses 80% of `capacity_`, using the same `acquire` load already used by `size()`/`committed_view()`/`query()` for consistency (with the same caveat those already carry: `emplace`'s `fetch_add` is still only `relaxed`, so the pairing is imperfect but consistent with existing convention). `Ingester::nearFull()` added as a thin `const` delegation, matching `committed()`.

**Scoped deliberately small:** this is genuinely the biggest item on the roadmap — deciding what "flush" means (write to an immutable segment + start a fresh `MemTable`), extending `query()` to search across multiple segments, and eventual compaction (merging old segments) are all still ahead, likely each its own session. Today was just the detection piece, the natural, self-contained entry point.

**Bugs caught before shipping, same familiar classes:** `[[nodisacrd]]` typo (silently ignored by the compiler rather than erroring, since unknown attributes are ignored — would have silently lost the discard-warning protection); `Ingester::nearFull()`'s definition initially missing the `Ingester::` scope qualifier (same class of bug as the very first `emplace`/`ingest` definitions); declaration/definition `const` mismatch between the header and `.cpp`.

## 2026-08-12 — Ring-buffer wraparound, proven under real concurrent load

**Built:** stage 3 of the `LockFreeQueue` plan — actual wraparound instead of a queue that fills once and stays full. `head_`/`tail_` stay as plain ever-increasing counters; wrapping happens only at the point of indexing into `storage_`, via `slot & mask_` (bitmask) instead of `slot % capacity` (modulo) — valid only because capacity is required to be a power of 2, enforced with an `assert` in the constructor. `push`'s overflow check changed from "have I ever exceeded capacity" to "are there already `capacity` many *unconsumed* items right now" (`slot - tail_.load(acquire) >= capacity_`), which meant `push` now needs to read `tail_` for the first time. Fixed the resulting acquire/release gap: `pop`'s `tail_.fetch_add` was `relaxed`, with nothing for `push`'s `acquire` load to actually pair with — changed to `release`, closing a real (if previously latent) race where a producer could start overwriting a slot before the consumer's read of the old data in that slot had actually finished, corrupting the packet mid-read.

**Bugs caught before they shipped:** `mask_`/`capacity_` were initially declared `std::atomic`, despite being set once and never written again — harmless but wasteful, and their array-indexing usage (`slot & mask_`) relied on `std::atomic`'s implicit conversion, silently defaulting to the strongest (`seq_cst`) ordering inconsistent with the deliberate `relaxed`/`acquire` choices elsewhere; made both plain `std::size_t`. Missing `#include <cassert>`. Initializer list order didn't match declaration order (harmless here since none of the initializations depended on each other's values, but the same class of subtlety as `Ingester`'s `ingested_count_` needing `table_` initialized first).

**The real debugging arc — three separate causes stacked on top of each other, in order of discovery:** (1) queue capacities passed from `main.cpp` (`10000`) weren't powers of 2, silently breaking the bitmask trick and aliasing different sequence numbers onto the same array slot — the `assert` meant to catch this was compiled out, since Release builds define `NDEBUG`. (2) After fixing capacities, two producer threads' loop bounds had drifted from `1000` to `10060`/`2000` during earlier edits — an accidental change, not a queue bug, caught by noticing committed counts didn't match any correct behavior. (3) After fixing the loop bounds, a small queue (`256` capacity, deliberately sized to force wraparound) still under-delivered (`257`/`1000` committed) with hundreds of "queue full, packet dropped" messages — not a bug either: producers ran with no backpressure, so a slow-to-schedule consumer meant the queue filled almost instantly and everything afterward silently dropped. Fixed by making producers retry (`while (!queue.push(...))`) instead of dropping on failure, which naturally throttles them to the consumer's actual drain rate.

**Verified:** with real backpressure in place, `Stream B` (queue capacity `256`) successfully committed all `1000` packets — only possible if the ring genuinely wrapped and reused slots multiple times as the consumer drained them, not just a coincidentally-large buffer. All three streams: `1000/1000/1000`, zero drops, zero rejections.

## 2026-08-11 — LockFreeQueue consumer side + the ordering lesson that mattered most

**Built:** `LockFreeQueue::pop()` — single-consumer read side, no shifting (the array never moves; `tail_` just advances past consumed slots, same "index moves, data stays put" idea as the ring buffer in the Disruptor paper). Empty-queue case expressed with `std::optional<TelemetryPacket>` (C++'s equivalent of Rust's `Option<T>`), not a sentinel value. Then wired up the actual stage 2 goal: a dedicated writer thread that drains the queue and is the *only* caller of `emplace`/`ingest()`, with three producer threads pushing and a `producers_done` atomic flag so the writer knows when to stop — checked *after* attempting a pop, never before, so packets still in flight when producers finish don't get silently dropped.

**The theory, and where it actually applied:** `MemTable`'s own `size_.fetch_add(relaxed)` conflates two things the Disruptor paper keeps separate — a *claim* (I've reserved a slot) and a *publish* (my write to that slot is actually visible to other threads, via a `release` paired with a reader's `acquire`). `MemTable::emplace`'s own comment already half-admits this ("in a real SPSC ring buffer this release would be on a separate head index"). This gap is currently latent — it doesn't bite because nothing reads concurrently with a write today — but it's the textbook shape of a bug that only shows up once a genuine reader exists.

**The real lesson — and it wasn't the one we went looking for:** first attempt at the stress test had three producer threads all writing to *one* stream, all generating identical/overlapping timestamp ranges, funneled through one writer. Result: the writer processed data in whatever order it happened to arrive from the queue, which had no relationship to timestamp order — `ingest_packets` correctly rejected the resulting out-of-order batches, in a stuck loop identical to the original mutex-race symptom. Tried to fix it by offsetting each producer's timestamp range — didn't help, because **arrival order in a concurrent queue is controlled by OS thread scheduling, not by the values being pushed.** Disjoint value ranges don't produce disjoint arrival-time ranges for unsynchronized threads; there is no clever data-generation trick that fixes this.

Considered building a proper fix (buffer-and-sort inside the writer, or watermark-style out-of-order handling like Flink/Kafka Streams use for genuinely independent clock sources) — then realized the stress test was testing the wrong scenario entirely. Multi-stream isolation was already built specifically to solve "independent producers shouldn't interfere with each other" — but it solves it for *different* streams, not for three unsynchronized threads racing on the *same* stream, which was never a realistic scenario (a real deployment has one authoritative source per stream, not three competing feeds for one ticker). Real systems that need genuine cross-source ordering (databases, exchanges) don't reconstruct order from independently-generated timestamps at all — they define order as *whatever sequence reaches a single serialization point* (the WAL writer, the matching engine) and treat that as ground truth.

**Fixed:** rebuilt the stress test around three *separate* streams (`stream_a`/`b`/`c`, distinct `stream_id`s `3`/`4`/`5`, each with its own `Ingester`, `LockFreeQueue`, producer thread, writer thread, and completion flag) instead of three threads fighting over one. Added `Ingester::committed()` (a thin wrapper over `MemTable::size()`) to get real visibility into results. Verified: all three streams committed exactly 1000/1000 packets, concurrently, with zero rejections — the single-writer principle working correctly once applied to the problem it actually solves.

## 2026-08-03 — LockFreeQueue scaffolded: producer-side push, no wraparound

**Built:** `zcpy::LockFreeQueue` (`include/zcpy/queue.hpp`, `src/cpp/queue.cpp`) — stage 1 of the single-writer-principle plan from last session. Fixed-capacity `std::vector<TelemetryPacket>` storage, an `std::atomic<std::size_t> head_` producers claim via `fetch_add` (same pattern as `MemTable::emplace`), bounds-checked with a rollback on overflow. No consumer/reader side yet, no wraparound — just proving the producer side (`push`) is a real, working implementation, not a stub.

**Theory studied to get the design right this time:** read through the LMAX Disruptor paper and Preshing's lock-free/memory-order posts. Worked through `MemTable::emplace`'s own comment ("In a real SPSC ring buffer this release would be on a separate head index") and identified a real, if currently latent, gap: `size_`'s `fetch_add(relaxed)` happens *before* the data write, with no subsequent `release` operation — so a reader's `acquire` load of `size_` has no formally-guaranteed pairing proving the data write is visible. Works today only under the single-producer contract; the fix (splitting "claim" from "publish" into two separate steps, matching Disruptor's claim-sequence/cursor split) is deferred to `LockFreeQueue`'s consumer side, which doesn't exist yet — no reader means this gap doesn't bite today.

**Bugs hit while scaffolding:** `std::vector<TelemetryPacket>` needs the *complete* type to allocate storage — `queue.hpp` only transitively sees `memtable.hpp`'s forward declaration of `TelemetryPacket`, causing "incomplete type" errors until `queue.cpp` added `#include "zcpy_bridge/lib.h"` (the cxx-generated header with the full definition) — same lesson as `Ingester`'s `MemTable` value-member requirement, now recurring in a new spot.

Next: stage 2 — the dedicated writer thread that drains the queue and becomes the *only* caller of `Ingester::emplace`/`ingest()`.

## 2026-08-02 — Found a real data race under concurrency, before it shipped

**Built:** a multi-threaded stress test in `main.cpp` — three `std::thread`s, each looping `emplace`/`ingest()` calls against the *same* `Ingester` concurrently. Added `-fsanitize=thread` support via a new CMake option, `ZCPY_ENABLE_TSAN` (default `OFF`, since ThreadSanitizer roughly doubles memory use and slows execution 5-15x — not something to leave on by default). Verified the option works from a completely clean `rm -rf build` reconfigure, not just a stale cached command-line flag.

**Bug found — and it was loud enough to see without even needing the sanitizer report:** `Ingester::ingest()`'s `ingested_count_` is a plain `std::size_t`, unsynchronized. Concurrent threads calling `ingest()` could all read the same stale count before any of them updated it, causing a lost update — the counter got stuck, and every subsequent call resubmitted the same already-processed slice forever, visible as thousands of identical repeated `non-monotonic timestamp` rejections in the output.

**Fixed:** added `ingest_mutex_` (`std::mutex`) to `Ingester` and wrapped `ingest()`'s entire read-check-submit-update sequence in a `std::lock_guard`, so only one thread can execute that critical section at a time. This resolves the specific lost-update race.

**Deeper problem identified, not yet fixed:** the mutex doesn't address a separate issue — `MemTable::emplace`'s atomic slot-claim (`size_.fetch_add`) guarantees memory safety (no two threads ever write the same slot) but says nothing about *timestamp order*. Concurrent producers could get slots assigned in an order that doesn't match their timestamps, silently breaking the sorted-array invariant `query()`'s binary search depends on — a correctness bug ThreadSanitizer can't catch, since no memory is unsafely shared.

**Direction chosen:** rather than patch this with a mutex (which would undercut the whole "lock-free multi-producer" goal), decided to build toward the single-writer principle — the pattern used in the LMAX Disruptor architecture. Multiple producer threads push into a lock-free MPSC queue (reusing the same atomic-fetch-add slot-claim pattern already proven safe in `MemTable::emplace`); a single dedicated writer thread drains it and performs the actual `emplace`/`ingest()` calls sequentially, guaranteeing order without ever blocking producers. Staged as: (1) build the queue's producer side only, bounded, no wraparound; (2) add the dedicated writer thread; (3) add ring-buffer wraparound for indefinite operation.

## 2026-08-01 — `Ingester`: bundling MemTable + stream_id into one object

**Built:** a new class, `zcpy::Ingester` (`include/zcpy/ingester.hpp`, `src/cpp/ingester.cpp`), owning a `MemTable` and a `const uint32_t stream_id_` together. Exposes `emplace(timestamp_ns, value)` and `ingest()` — the latter internally slices only the packets not yet submitted (tracked via a private `ingested_count_`, seeded from `table_.size()` at construction so recovered packets from a prior run aren't resubmitted) and calls `zcpy::ingest_packets(stream_id_, slice)`. Callers never type a raw `stream_id` again. `main.cpp`'s AMD/NVDA blocks were rewritten around it: `zcpy::Ingester amd{"amd.bin", 64, 1};` replaces the old `unique_ptr<MemTable>` + manual slice-building + manually-typed stream ID at every call site.

**Why this exists:** a session ago, `main.cpp` had a real bug — NVDA's batch was accidentally validated against AMD's `stream_id`. The compiler didn't catch it because nothing linked a `MemTable` to its `stream_id`; they were just two separately-typed values kept in sync by convention. `Ingester` makes that mismatch structurally impossible: there's only one object to reason about per stream, and its `ingest()` method always uses its own `stream_id_`.

**C++ mechanics reinforced along the way:** member initialization order always follows *declaration* order in the class, not the order written in the initializer list — this is why `ingested_count_` (needing `table_.size()`) must be declared *after* `table_` in the header. Also: `stream_id_` was made `const` since it's set once at construction and never mutated again — no atomic needed, since atomics only matter for values that are *written* concurrently, and this one never is after construction.

## 2026-07-29 — Group commit proven: batching amortizes the fsync floor ~100x

**Built:** `BM_IngestBatch` — ingests 100 packets per `ingest_packets` call instead of 1, dividing each measured latency by `kBatchSize` before storing it, so the resulting p99 reflects *effective per-packet cost* rather than per-call cost. No new WAL code was needed: `wal::append` already takes a `&[TelemetryPacket]` slice and does exactly one `write_all` + one `sync_all` for the whole slice, regardless of how many packets are in it — group commit was already the mechanism, just never benchmarked with a realistic batch size before today.

**Result:** effective per-packet p99 dropped from 6.04 ms (`BM_IngestFull`, 1 packet/call) to 60.5 µs (`BM_IngestBatch`, 100 packets/call) — a ~100x reduction. Mean per-packet cost dropped by roughly the same ratio (133 µs → ~1.3 µs, once `BM_IngestBatch`'s raw `CPU` figure is manually divided by 100). Confirms the fsync floor is a fixed per-call cost, not proportional to payload size — spreading it across more packets shrinks the effective per-packet cost almost linearly with batch size.

**Bugs caught along the way:** (1) Google Benchmark auto-calibrates by calling the benchmark function multiple times before settling on an iteration count — each call resets local variables like `counter`, but `LAST_TS_MAP` is a process-wide static that doesn't reset between those calls, causing spurious rejections. Fixed the same way as the other benchmarks: pin `->Iterations(N)` to skip calibration. (2) `BM_IngestBatch` initially reused `BM_IngestFull`'s file (`bench_ingest_full.bin`) — since all benchmarks run in one process, `MemTable`'s recovery scan picked up thousands of leftover packets, misaligning the slice-offset math (`counter`-based, assumed an empty table) against the actual slot indices `emplace` returned. Fixed by giving it its own dedicated file.

**Clarified along the way:** `Time`/`CPU` (Google Benchmark's own columns) always measure cost *per loop iteration*, with zero awareness of what's inside that iteration — they don't automatically divide by batch size. `p99_ns` is a fully custom metric: every value in `latencies_ns` is manually divided by `kBatchSize` at insertion time, before sorting and taking the percentile. Two independent measurement systems reported side by side in the same output row, not the same number processed twice.

## 2026-07-29 — Read-path benchmark: BM_Query closes the performance story

**Built:** `BM_Query` in `bench_ingest.cpp` — fills a table with 5,000,000 packets (timestamps starting at `1`, never `0`, since `0` is the recovery-scan sentinel for "empty slot"), then times `MemTable::query` doing a binary-search time-range lookup against that dataset. Result: 81.1 ns mean, 125 ns p99.

**Bugs caught while writing it:** (1) a malformed `for` loop header (`100000, 1` isn't a valid condition); (2) the fill loop never advanced its own counter, so every packet would have gotten the identical timestamp; (3) the query range wasn't scaled to match the stored timestamps (multiples of 1,000), so it would have searched an empty range every call; (4) starting the fill loop at `0` instead of `1` — would have collided with the zero-timestamp recovery sentinel; (5) `query()`'s return value was discarded, triggering a `[[nodiscard]]` warning and risking dead-code elimination — fixed with `benchmark::DoNotOptimize`.

**Result — the full performance picture is now three numbers:** write path (`emplace`, 28.7 ns mean / 42 ns p99), read path (`query`, 81.1 ns mean / 125 ns p99), and durable ingest (`emplace` + `ingest_packets` with WAL fsync, 225 µs mean / 6.17 ms p99). Write and read are both sub-microsecond, consistent with `O(log n)` binary search over 5M entries (~22 comparisons); only the fsync-durable path pays real disk I/O cost.

## 2026-07-29 — AMD/NVDA end-to-end proof: two live streams through the full stack

**Built:** `main.cpp`'s AMD/NVDA blocks now exercise the complete path, not just `MemTable`-level isolation: `emplace` 64 packets into each table, build a `rust::Slice` from each table's own `committed_view()`, and call `zcpy::ingest_packets` with distinct stream IDs (AMD = `1`, NVDA = `2`). Both streams validated and accepted all 64 packets independently — proving `LAST_TS_MAP` and the per-stream WAL genuinely don't interfere with each other, not just that they're structurally separate.

**Bugs caught while wiring this up:** (1) tried calling `ingest_packets` as a `MemTable` method (`amd_table->ingest_packets(...)`) — it's a free function from the Rust bridge, not something `MemTable` knows how to do; (2) passed the leftover adversarial-test array (`stale`) instead of each table's own freshly-emplaced data — would have validated data that was never actually written to either table; (3) used `->` instead of `.` on `std::span` values (`committed_view()` returns a value, not a pointer — only `unique_ptr<MemTable>` needs `->`); (4) passed AMD's stream ID (`1`) to NVDA's `ingest_packets` call — a silent correctness bug the compiler can't catch, exactly the fragility of manually keeping a `MemTable` and its `stream_id` in sync by convention rather than by structure.

**Design note:** that last bug is the concrete case for the `Ingester` handle already on the roadmap — bundling a `MemTable` and its `stream_id` into one object would make this class of mistake impossible instead of just avoidable.

## 2026-07-29 — Per-stream WAL: multi-stream support fully wired end-to-end

**Built:** `wal.rs`'s three functions (`append`, `torn_tail_detection`, `replay`) all gained a `stream_id: u32` parameter and now derive a per-stream filename (`format!("wal_{}.bin", stream_id)`) instead of the hardcoded `"wal.bin"`. The single cached `WAL_FILE: Mutex<Option<File>>` was replaced with `WAL_MAP: LazyLock<Mutex<HashMap<u32, File>>>` — one open file handle per stream, all behind one lock. `WAL_REPLAY` in `lib.rs` became `WAL_REPLAY_MAP: LazyLock<Mutex<HashMap<u32, Vec<TelemetryPacket>>>>` for the same reason — a single shared replay buffer would let one stream's `wal_replay_len` call silently overwrite another's before `wal_replay_packet` read it back.

**Bug caught before it shipped:** an early draft of `wal_replay_len` tried to `get_mut` a stream's entry from the map *before* ever inserting it — always `None`, always panics on `.unwrap()`. Not a compile error — a runtime-only bug, since `Option::unwrap()` on `None` is only checked when the code actually runs. Fixed by capturing the length from the freshly-computed `Vec` directly, then inserting it into the map, instead of inserting and immediately reading back out.

**Design note on locking:** `WAL_MAP` uses one lock for the whole map rather than a lock per stream. This means two streams' WAL writes serialize behind each other even though they're logically independent — a real bottleneck under concurrent multi-threaded ingestion, but a non-issue today under the documented single-producer contract (one thread, one stream at a time). Documented as a known future optimization (nested per-stream locks behind a fast outer lookup) rather than built now, since building it today would optimize for a workload that doesn't exist yet.

**Verified:** full run — recovery, WAL replay, ingest, both adversarial validation tests, range query, and both isolated AMD/NVDA streams — all pass with `stream_id` threaded through every layer (`MemTable`, `LAST_TS_MAP`, `WAL_MAP`, `WAL_REPLAY_MAP`).

## 2026-07-28 — Per-stream LAST_TS gate on the Rust side

**Built:** `ingest_packets` and `seed_last_ts` both gained a `stream_id: u32` parameter — chose an integer over a string key since streams can be many instances of "the same kind of thing" (no natural unique name) and hashing a `u32` is cheaper than hashing a string on a per-packet hot path. `LAST_TS` (a single global `AtomicU64`) was replaced with `LAST_TS_MAP: LazyLock<Mutex<HashMap<u32, u64>>>` — keyed by stream, one high-water mark per stream instead of one for the whole process. `LazyLock` was necessary rather than a plain `static` initializer because `HashMap::new()` isn't a `const fn` (its default hasher seeds itself with runtime randomness), unlike `Vec::new()`.

**Bug caught before it shipped:** an early draft read the map (`.lock()`) and then, later in the same function, locked it again while the first `MutexGuard` was still in scope — `std::sync::Mutex` isn't reentrant, so this would have deadlocked (hung forever, not panicked) the first time `ingest_packets` accepted a batch. Fixed by wrapping the read in its own nested block so the guard drops before the second lock.

**Verified:** rebuilt with all five C++ call sites (`main.cpp` ×4, `bench_ingest.cpp` ×1) updated to pass `stream_id = 0` for the existing single-stream flow; full run — recovery, WAL replay, ingest, both adversarial validation tests, range query — behaves identically to before.

**Known gap, not yet fixed:** the WAL (`wal.rs`) is still one global `wal.bin` file. AMD and NVDA now have separate `MemTable`s and separate `LAST_TS` gates, but would still share one WAL file if routed through `ingest_packets` today — that's the next step.

## 2026-07-27 — Multi-stream proof: per-stream MemTable isolation

**Built:** `MemTable`'s constructor now takes a filename (`const std::string&`) instead of hardcoding `"memtable.bin"` — `MemTable(const std::string& filename, std::size_t capacity = kDefaultCapacity)`. Since `MemTable` can't be copied or moved (deleted constructors), multiple instances are held via `std::unique_ptr`. `main.cpp` now constructs two independent streams (`amd.bin`, `nvda.bin`) alongside the original table, emplaces into each, and prints all three buffer addresses — confirmed three distinct addresses, three distinct files, no shared state.

**Design decision:** chose one `MemTable` per stream over a single shared buffer with a `stream_id` tag. A shared buffer would break the binary-search read path's core invariant (the whole buffer being one globally sorted array by timestamp) and require rebuilding per-stream separation by hand anyway. Per-stream tables get that isolation structurally, for free.

**Known gap, not yet fixed:** `LAST_TS`, `ingest_packets`, and the WAL are still global on the Rust side. AMD and NVDA are proven isolated at the `MemTable`/C++ level, but are not yet safe to route through `ingest_packets` — one stream's timestamps would incorrectly gate the other's. That's the next multi-stream step: making the validation gate and WAL per-stream too.

## 2026-07-26 — Fixed WAL file-reopen: p99 dropped 8x

**Built:** `wal::append` no longer reopens `wal.bin` on every call. A `static Mutex<Option<File>>` caches the file handle across calls — opened once on first use, reused afterward. Getting a usable `&mut File` out of the cached `Option` without moving it out of the `Mutex` guard: check `guard.is_none()`, open and store via `*guard = Some(file)` if empty, then `guard.as_mut().unwrap()` to borrow it in place.

**Result:** `BM_IngestFull` mean CPU dropped 251 µs → 128 µs (~2x); p99 dropped 48.0 ms → 6.07 ms (~8x). The p99 improvement is much larger than the mean improvement — the file-reopen was an intermittent, spiky cost (filesystem metadata churn on open/close), not a constant one, so removing it disproportionately helped worst-case latency.

**What's left as the real floor:** `fsync` itself. 128 µs mean is now roughly in line with typical single-fsync latency — that cost doesn't go away without batching multiple writes into one fsync call (group commit), which is a bigger architectural change, not a bug fix.

## 2026-07-25 — Full-path benchmark: fsync-durable ingest cost

**Built:** `BM_IngestFull` — times `emplace` + `ingest_packets` together (FFI call, Rust validation, WAL append with fsync). Passes a length-1 slice of just the newest packet per call (`table.data() + (counter - 1)`), avoiding the same re-validation-of-everything bug the `recovered` slice fix in `main.cpp` already caught — passing the growing `committed_view()` here would re-validate the whole WAL history on every call instead of just the new packet.

**Result:** 251 µs mean / 48.0 ms p99 — roughly a million-times slower than the write-only path (29.3 ns / 42 ns), entirely attributable to `fsync`. Ruled out the `eprintln!` debug logging in `ingest_packets` as a factor (removing it barely moved the numbers) — confirmed the cost is real I/O, not print overhead.

**Root cause of the fat p99 tail:** `wal::append` reopens `wal.bin` from scratch on every call (`OpenOptions::new().open(...)` inside the function) before writing and fsyncing — full open/close syscall cost stacked on top of the fsync itself, every packet. Not fixed yet.

**Context vs production systems:** most real WAL-based engines (RocksDB, Kafka) don't fsync per write — they batch many writes into one fsync (group commit) or skip local fsync and rely on replication instead. Per-write fsync, which this benchmark measures, is the deliberately slow/safe end of the spectrum.

Next: keep the WAL file handle open across calls instead of reopening every time; longer-term, batch fsyncs across multiple writes (group commit).

## 2026-07-24 — First real benchmark: write-path p99

**Built:** `bench/bench_ingest.cpp` — `BM_Ingest` times `MemTable::emplace` in isolation (no FFI, no WAL). Fixed at 5,000,000 iterations via `->Iterations(...)` instead of Google Benchmark's default auto-scaling, after discovering emplace is cheap enough that auto-scaling could exceed any reasonable pre-allocated table capacity. Manually timed each call with `steady_clock::now()` around it, collected into a sorted vector, and reported p99 via `state.counters`.

**Result:** mean 2.70 ns per `emplace` (Release build, no manual timing overhead). With manual per-call timing overhead included (needed to compute p99), mean rises to 29.1 ns and p99 lands at 42 ns — still sub-microsecond.

**Bugs hit:** stale `memtable.bin` from a prior failed run ate into table capacity before the loop even started (recovery scan on construction) — fixed by deleting it between runs. Also needed `CMAKE_BUILD_TYPE=Release`; Debug build timings are unreliable (Google Benchmark warns about this directly).

**Note on precision:** average latency, not p99, is what Google Benchmark's built-in timer reports. Getting p99 required manually timing every call and computing the percentile ourselves — the built-in aggregate timer can't expose that.

Next: benchmark the full path (`emplace` + `ingest_packets`, including WAL fsync) for comparison.

## 2026-07-22 — Google Benchmark wired into CMake

**Built:** `zcpy_bench` target added via `FetchContent` (Google Benchmark), same pattern as Corrosion. Links `zcpy_bridge`/`zcpy` so it can time the full FFI path, not just Rust in isolation (criterion can't cross the bridge). `-O2 -march=native` set explicitly.

**Next problem:** `LAST_TS` will reject repeated timestamps across benchmark iterations — need fresh monotonic timestamps per loop. `bench/bench_ingest.cpp` not written yet.

## 2026-07-21 — Read path: binary search time-range query

**Built:** `MemTable::query(uint64_t start_ns, uint64_t end_ns)` in `memtable.cpp`. Uses `std::lower_bound` to find the first packet with `timestamp_ns >= start_ns` and `std::upper_bound` to find the first packet past `end_ns`. Returns `std::span<const TelemetryPacket>` — a non-owning slice directly into the mmap'd slab. Zero copy: no data moved, just two pointers into existing memory.

**Bug hit:** `upper_bound` comparator had operands reversed (`p.timestamp_ns < ts` instead of `ts < p.timestamp_ns`), causing `higher < lower` and a `size_t` underflow → 18446744073709551560 packets returned. Fixed by restoring the correct comparator. Rule: comparator body is always `first_param < second_param`; only the parameter order differs between `lower_bound` and `upper_bound`.

**Verified:** `query(base, base + 3000)` returns exactly 4 packets on a fresh run.

Next: benchmarks (ingest throughput + p99 latency), then multi-stream support.

## 2026-07-20 — WAL crash replay + fsync + torn tail detection

**Built:** Three remaining WAL pieces.

`fsync` — `file.sync_all()` added to `append` after `write_all`. Blocks until the OS confirms bytes hit physical storage. Without it, `write_all` only reaches the OS buffer; a power cut before the OS flushes would silently lose the WAL entry.

`torn_tail_detection` — new function in `wal.rs`. Opens `wal.bin` with write access, checks `file_size % 16`. If not a multiple of 16, a partial packet was written before a crash; `set_len` truncates back to the last clean 16-byte boundary. Missing file returns `true` — nothing to repair.

Crash replay — `wal_replay_len(memtable_count)` and `wal_replay_packet(index)` exposed across the cxx bridge. `wal_replay_len` calls `wal::replay`, caches the result in a static `Mutex<Vec<TelemetryPacket>>`, and returns the count of missing packets. `wal_replay_packet` returns one packet by index. `main.cpp` loops over the count and emplaces each packet back into the memtable before the normal write loop. Verified: deleting `memtable.bin` and restarting correctly replays all 48 WAL packets before writing 8 new ones.

**Why the static Vec:** `Vec<TelemetryPacket>` can't cross the cxx bridge directly — cxx only allows simple types. Caching on the Rust side and fetching one packet at a time keeps the bridge clean.

Next: read path — binary search over the mmap'd slab for time-range queries.

## 2026-07-18 — Write-ahead log (append path)

**Built:** `src/wal.rs` — new Rust module with `pub fn append(packets: &[TelemetryPacket]) -> bool`. Opens `wal.bin` with `O_APPEND | O_CREAT`, reinterprets the packet slice as raw bytes via an unsafe `slice::from_raw_parts` cast, and writes them in one `write_all` call. Wired into `ingest_packets` in `lib.rs`: WAL is written after validation passes and before `LAST_TS` is updated — if the WAL write fails, the function returns 0 (no acknowledgement without durability). Verified: after two runs `wal.bin` is 256 bytes and its first 256 bytes are identical to `memtable.bin`.

**Bug fixed along the way:** `main.cpp` was passing `committed_view()` — all packets including recovered ones — to `ingest_packets`. On run 2, `LAST_TS` was seeded to the last recovered timestamp, so packet 0 of the full view (an old packet with a lower timestamp) failed validation immediately. Fixed by capturing `table.size()` before the write loop and slicing the view to only the newly emplaced packets (`view.data() + recovered`, `view.size() - recovered`).

**Design note:** `wal.bin` stores the same raw 16-byte struct layout as `memtable.bin` — no serialization, same zero-cost write path. Sequential appends are the cheapest disk operation; the WAL never rewrites old bytes so a crash can't corrupt prior records. Torn tail is detectable: `file_size % 16 != 0`.

Next: add `wal.bin` to `.gitignore`, then torn-tail detection and crash replay.

## 2026-07-18 — Gate persistence across restarts

**Built:** `seed_last_ts(u64)` — first new FFI function since the scaffold. After the
recovery scan, C++ passes the last recovered packet's timestamp across the bridge so
the Rust gate's high-water mark (`LAST_TS`) starts where the previous run ended,
instead of at 0.

**Why it was needed:** `LAST_TS` is process state; it died with the process while
`memtable.bin` didn't — the same durable-data/amnesiac-counter bug as the Day-2
recovery scan, one layer up. Unseeded, a restarted engine would accept batches that
overlap data already on disk.

**Design note:** the recovered tail lives on the C++ side, the gate on the Rust side —
someone has to carry the value across at startup. A one-line bridge function beats
persisting Rust-side state separately.

Next: write-ahead log (append path first, then fsync contract, then replay).

## 2026-07-13 — Ingestion validation gate (Rust)

**Built:** monotonic-timestamp validation in `process_batch` — a single pass that
checks each timestamp is strictly greater than the previous, seeded with the
cross-batch high-water mark so within-batch and cross-batch checks collapse into one
loop. All-or-nothing: any violation rejects the whole batch and leaves no state
behind. `LAST_TS: AtomicU64` added in lib.rs (single-producer by contract; the
`load → validate → store` TOCTOU is acknowledged and documented rather than locked).
main.cpp gained two adversarial self-tests — an internally out-of-order batch and a
stale batch — with a non-zero exit code if either is accepted.

**What broke — the best bug so far:** the new validator immediately rejected the
*good* batch. Root cause: main.cpp hardcoded the same timestamps every run, so after
two persisted runs the file contained the same time range twice — genuinely
non-monotonic data. The gate was right; the writer was wrong. Fixed by deriving each
run's timestamp base from the recovered count, so runs append monotonically.

**Second lesson:** the fix initially "passed" only because `memtable.bin` had been
deleted between runs — the test was validating fresh state, not the fix. Caught by
re-reading the diff and re-running with a prediction ("run 2 must fail"). Tests only
prove something when you know why they pass.

## 2026-07-11 — Startup recovery + explicit flush

**Built:** recovery scan in the MemTable constructor — walk the mapped slab until the
first zero timestamp and store that index into `size_`. Sound because `ftruncate`
guarantees zero-fill and no valid packet has timestamp 0. Also `flush()` with
`msync(MS_ASYNC)` (request persistence without blocking the write path; the
destructor's `MS_SYNC` remains the guaranteed flush), and main.cpp decoupled table
capacity (64) from batch size (8).

**The bug it fixed:** data persisted across runs but the committed count didn't —
a restarted process saw valid packets and a `size_` of 0, and silently overwrote
slot 0 onward. Invisible in testing because reruns wrote identical bytes.

**Known limitation, accepted for v0.1:** the zero-timestamp sentinel assumes writes
commit in order and timestamps are never 0. Real engines use an explicit header or
WAL instead — which is where this is headed.

## 2026-07-06 — mmap-backed persistence

**Built:** replaced `aligned_alloc` with the mmap lifecycle in the MemTable:
`open(O_RDWR|O_CREAT)` → `ftruncate` to capacity → `mmap(PROT_READ|PROT_WRITE,
MAP_SHARED)` → `close(fd)`; destructor does `msync(MS_SYNC)` → `munmap`. Every error
path checked (a failed `ftruncate` otherwise surfaces later as SIGBUS on first
write — the failure far from its cause). Verified with `xxd`: packet bytes present
in `memtable.bin` after process exit.

**The point:** writes into the slab now *are* writes into the file — the kernel page
cache is the write buffer and there is no serialize step. The memory image is the
file format: zero-copy extended from the FFI boundary down to disk. Accepted trade:
the file is tied to this architecture's endianness and struct layout (the kdb+/LMDB
trade).

## 2026-06-29 — Scaffold: hybrid build + zero-copy FFI proof

**Built:** the full skeleton. CMake + Corrosion (FetchContent) drives Cargo and links
the Rust staticlib into the C++ executable; cxx bridge defines the shared 16-byte
`TelemetryPacket` and passes batches as `rust::Slice` (pointer + length). MemTable
v0: cache-line-aligned `aligned_alloc` slab with atomic single-producer slot claims.
main.cpp proves the zero-copy claim at runtime — C++ and Rust print the same buffer
address.

**Build gotchas worth recording:** `corrosion_add_cxxbridge` prepends `src/` itself
(pass `FILES lib.rs`, not `src/lib.rs`) and emits the generated header as
`zcpy_bridge/lib.h`, not `src/lib.rs.h`.
