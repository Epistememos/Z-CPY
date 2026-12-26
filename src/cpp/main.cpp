#include "zcpy/memtable.hpp"
#include "zcpy/ingester.hpp"
#include "zcpy/queue.hpp"

// cxx-generated header: defines TelemetryPacket (in namespace zcpy) and
// declares `zcpy::ingest_packets(rust::Slice<const TelemetryPacket>) -> size_t`.
// Also transitively includes <rust/cxx.h> for the rust::Slice template.
#include "zcpy_bridge/lib.h"

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <optional>


int main() {
    constexpr std::size_t kBatchSize = 8;
    constexpr std::size_t kTableCapacity = 64;

    // Allocation lives entirely on the C++ side.
    zcpy::MemTable table{"memtable.bin", kTableCapacity};
    std::printf("[C++] Recovered %zu packets\n", table.size());

    // Synthetic batch generation.
    const std::uint64_t base = 1'000'000'000ULL + table.size() * 1'000ULL;
    if (table.size() > 0) {
        zcpy::seed_last_ts(0, table.data()[table.size() - 1].timestamp_ns);
    }

    if (!zcpy::wal_startup_check(0)) {
        std::fputs("[C++] WAL repair failed\n", stderr);
        return EXIT_FAILURE;
    }

    // WAL replay.
    const std::size_t replay_count = zcpy::wal_replay_len(0, table.size());
    for (std::size_t i = 0; i < replay_count; ++i) {
        const auto pkt = zcpy::wal_replay_packet(0, i);
        table.emplace(pkt.timestamp_ns, pkt.value);
    }
    if (replay_count > 0) {
        std::printf("[C++] Replayed %zu packets from WAL\n", replay_count);
    }

    // Capture the current size for the zero-copy FFI call.
    const std::size_t recovered = table.size();

    // Populate the MemTable with a batch of synthetic telemetry.
    for (std::uint64_t i = 0; i < kBatchSize; ++i) {
        const bool ok = table.emplace(
            base + i * 1'000ULL,          // t0 + i * 1 microsecond
            static_cast<double>(i) * 0.1  // synthetic signal ramp
        );
        if (!ok) {
            std::fputs("[C++] MemTable overflow — raise kBatchSize\n", stderr);
            return EXIT_FAILURE;
        }
    }

    const auto view     = table.committed_view();   // non-owning span
    const auto* cpp_ptr = view.data();              // stable address under test

    std::printf("[C++] MemTable buffer  @ %p  (%zu packets, %zu bytes)\n",
                static_cast<const void*>(cpp_ptr),
                view.size(),
                view.size() * sizeof(zcpy::TelemetryPacket));

    // Zero-copy FFI call. The TelemetryPacket slab is not touched by any
    // allocator on the Rust side.
    const rust::Slice<const zcpy::TelemetryPacket> rs_slice{view.data() + recovered, view.size() - recovered};

    const std::size_t ingested = zcpy::ingest_packets(0, rs_slice);

    // Rust prints its slice pointer to stderr above; it must match cpp_ptr.
    std::printf("[C++] ingest_packets   → %zu packets accepted\n", ingested);
    std::printf("[C++] Zero-copy proof  : C++ ptr %p == Rust-visible ptr (see stderr)\n",
                static_cast<const void*>(cpp_ptr));

    // Validation gate tests.
    // 1. Internally out-of-order: second timestamp goes backwards.
    const zcpy::TelemetryPacket out_of_order[] = {
        {.timestamp_ns = 2'000'000'000ULL, .value = 1.0},
        {.timestamp_ns = 1'500'000'000ULL, .value = 2.0},
    };
    const std::size_t r1 = zcpy::ingest_packets(0, {out_of_order, 2});
    std::printf("[C++] out-of-order batch → %zu accepted (expect 0)\n", r1);

    // 2. Internally ordered, but starts before the last accepted timestamp
    //    (good batch ended at t₀ + 7 µs) — exercises the cross-batch gate.
    const zcpy::TelemetryPacket stale[] = {
        {.timestamp_ns = 1'000'003'000ULL, .value = 3.0},
        {.timestamp_ns = 1'000'004'000ULL, .value = 4.0},
    };
    const std::size_t r2 = zcpy::ingest_packets(0, {stale, 2});
    std::printf("[C++] stale batch        → %zu accepted (expect 0)\n", r2);

    if (r1 != 0 || r2 != 0) {
        std::fputs("[C++] FAIL: validation gate accepted a bad batch\n", stderr);
        return EXIT_FAILURE;
    }

    const auto results = table.query(base, base + 3'000ULL);
    std::printf("[C++] query [base, base+3µs] → %zu packets\n", results.size());

    zcpy::Ingester test{"test.bin", 10000, 1};
    zcpy::Ingester nvda{"nvda.bin", 128, 2};

    for (std::uint64_t i = 0; i < 64; ++i) {
        const bool test_emplace = test.emplace(
            base + i * 1'000ULL,          // t0 + i * 1 microsecond
            static_cast<double>(i) * 0.1  // synthetic signal ramp
        );
        const bool nvda_emplace = nvda.emplace(
            base + i * 1'000ULL,          // t0 + i * 1 microsecond
            static_cast<double>(i) * 0.1  // synthetic signal ramp
        );
        if (!test_emplace || !nvda_emplace) {
            std::fputs("[C++] MemTable overflow — raise kBatchSize\n", stderr);
            return EXIT_FAILURE;
        }
    }

   
    const std::size_t test_ingest = test.ingest();
    std::printf("[C++] TEST MemTable buffer  with  (%zu packets, %zu bytes)\n",
                test_ingest,
                test_ingest * sizeof(zcpy::TelemetryPacket));

    const std::size_t nvda_ingest = nvda.ingest();
     // non-owning span             // stable address under test
    std::printf("[C++] NVDA MemTable buffer  with  (%zu packets, %zu bytes)\n",
                nvda_ingest,
                nvda_ingest * sizeof(zcpy::TelemetryPacket));
    
    std::printf("[C++] TEST ingest_packets  → %zu accepted\n", test_ingest);
    std::printf("[C++] NVDA ingest_packets  → %zu accepted\n", nvda_ingest);
    

    zcpy::Ingester stream_a{"stream_a.bin", 10000, 3};
    zcpy::Ingester stream_b{"stream_b.bin", 100, 4};
    zcpy::Ingester stream_c{"stream_c.bin", 1000, 5};
    zcpy::LockFreeQueue queue_a(16384);
    zcpy::LockFreeQueue queue_b(256);
    zcpy::LockFreeQueue queue_c(2048);
    std::atomic<bool> producers_done_a{false};
    std::atomic<bool> producers_done_b{false};
    std::atomic<bool> producers_done_c{false};

    std::thread t1 ([&base, &queue_a]() {
        for (std::uint64_t i = 0; i < 1000; ++i) {
            zcpy::TelemetryPacket t1_packet = {.timestamp_ns = base + i * 1'000ULL, .value = static_cast<double>(i) * 0.1 };
             while (!queue_a.push(t1_packet)) {
            // queue_a is full, wait for the consumer to free a slot
            }
        }

    });

    std::thread t2 ([&base, &queue_b]() {
        for (std::uint64_t i = 0; i < 1000; ++i) {
            zcpy::TelemetryPacket t2_packet = {.timestamp_ns = base + i * 1'000ULL, .value = static_cast<double>(i) * 0.1 };
            while (!queue_b.push(t2_packet)) {
                // queue_b is full, wait for the consumer to free a slot
            }
        }
    });

    std::thread t3 ([&base, &queue_c]() {
        for (std::uint64_t i = 0; i < 1000; ++i) {
            zcpy::TelemetryPacket t3_packet = {.timestamp_ns = base + i * 1'000ULL, .value = static_cast<double>(i) * 0.1 };
             while (!queue_c.push(t3_packet)) {
            // queue_c is full, wait for the consumer to free a slot
            }
        }
    });

    std::thread t4 ([&stream_a, &queue_a, &producers_done_a]() {
        while (true) {
            if (auto packet = queue_a.pop()) {
                stream_a.emplace(packet->timestamp_ns, packet->value);
                if (stream_a.ingest() && stream_a.nearFull()) {
                    stream_a.flush();
                }
            } else if (producers_done_a) {
                break;
            }
        }
    });

    std::thread t5 ([&stream_b, &queue_b, &producers_done_b]() {
        while (true) {
            if (auto packet = queue_b.pop()) {
                stream_b.emplace(packet->timestamp_ns, packet->value);
                if (stream_b.ingest() && stream_b.nearFull()) {
                    stream_b.flush();
                }
            } else if (producers_done_b) {
                break;
            }
        }
    });

    std::thread t6 ([&stream_c, &queue_c, &producers_done_c]() {
        while (true) {
            if (auto packet = queue_c.pop()) {
                stream_c.emplace(packet->timestamp_ns, packet->value);
                if (stream_c.ingest() && stream_c.nearFull()) {
                    stream_c.flush();
                }
            } else if (producers_done_c) {
                break;
            }
        }
    });
    

    t1.join();
    producers_done_a = true;
    t2.join();
    producers_done_b = true;
    t3.join();
    producers_done_c = true;
    
    t4.join();
    t5.join();
    t6.join();

    std::printf("[C++] Stream A committed: %zu packets\n", stream_a.total_committed());
    std::printf("[C++] Stream B committed: %zu packets\n", stream_b.total_committed());
    std::printf("[C++] Stream C committed: %zu packets\n", stream_c.total_committed());

    if (stream_a.total_committed() != 1000 || stream_b.total_committed() != 1000 || stream_c.total_committed() != 1000) {
        std::fputs("[C++] FAIL: a stream lost or duplicated packets\n", stderr);
        return EXIT_FAILURE;
    }
    

    // Flush test
    zcpy::Ingester flush_test{"flush_test.bin", 10, 67};
    for (std::uint64_t i = 0; i < 8; ++i) {
            flush_test.emplace(base + i * 1'000ULL, static_cast<double>(i) * 0.1);
    }

    if (flush_test.ingest() != 8 || !flush_test.nearFull()) {
        std::fputs("[C++] FAIL: flush test setup\n", stderr);
        return EXIT_FAILURE;
    }

    flush_test.flush();
    std::printf("[C++] Stream Flush Test committed: %zu packets\n", flush_test.committed());

    if (flush_test.committed() != 0) {
        std::fputs("[C++] FAIL: table not empty after flush\n", stderr);
        return EXIT_FAILURE;
    }

    for (std::uint64_t i = 8; i < 16; ++i) {
            flush_test.emplace(base + i * 1'000ULL, static_cast<double>(i) * 0.1);
    }

    if (flush_test.ingest() != 8 || !flush_test.nearFull()) {
        std::fputs("[C++] FAIL: 2nd flush test setup\n", stderr);
        return EXIT_FAILURE;
    }

    flush_test.flush();
    std::printf("[C++] Stream 2nd Flush Test committed: %zu packets\n", flush_test.committed());

    if (flush_test.committed() != 0) {
        std::fputs("[C++] FAIL: table not empty after 2nd flush\n", stderr);
        return EXIT_FAILURE;
    }

    //LockFreeQueue Test
    zcpy::LockFreeQueue queue_head_test(256);
    std::thread thread_head_test ([&base, &queue_head_test]() {
        for (std::uint64_t i = 0; i < 1000000; ++i) {
            zcpy::TelemetryPacket tht_packet = {.timestamp_ns = base + i * 1'000ULL, .value = static_cast<double>(i) * 0.1 };
            while (!queue_head_test.push(tht_packet)) {
            // retries until consumer has space
            }
        }

    });

    std::size_t counted_ts_errors = 0;
    std::size_t counted_val_errors = 0;
    // Pop until we cleared all the packets and count wrong timestamps
    for (std::uint64_t i = 0; i < 1000000; ++i) {
        const std::uint64_t timestamp_expected = base + i * 1'000ULL;
        const double val_expected = static_cast<double>(i) * 0.1;
        auto packet = queue_head_test.pop();
        while (!packet) {
            packet = queue_head_test.pop();   // wait for the producer
        }
        if (packet->timestamp_ns != timestamp_expected) {
            counted_ts_errors++;
        }
        if (packet->value != val_expected) {
            counted_val_errors++;
        }
    }
    thread_head_test.join();
    std::printf("[C++] Single producer head test reported: %zu non-matching timestamps\n", counted_ts_errors);
    std::printf("[C++] Single producer head test reported: %zu non-matching values\n", counted_val_errors);
    if (counted_ts_errors != 0 || counted_val_errors != 0) {
        return EXIT_FAILURE;
    }

    

    return EXIT_SUCCESS;
}
