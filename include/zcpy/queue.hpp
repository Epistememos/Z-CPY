#pragma once

#include "zcpy/memtable.hpp"  // for TelemetryPacket forward declare, or include directly
#include <vector>
#include <optional>


namespace zcpy {
    // Single producer, single consumer: one thread may call push(), one may call pop().
    class LockFreeQueue {
        public:
            explicit LockFreeQueue(std::size_t capacity);
            bool push(TelemetryPacket packet);
            std::optional<TelemetryPacket> pop();
        private:
            std::atomic<std::size_t> head_;
            std::atomic<std::size_t> tail_;
            std::size_t mask_;
            std::size_t capacity_;
            std::vector<TelemetryPacket> storage_;

    };
}