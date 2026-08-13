#include "zcpy/queue.hpp"
#include "zcpy_bridge/lib.h"
#include <cassert>

namespace zcpy {

LockFreeQueue::LockFreeQueue(std::size_t capacity)
    : head_(0), tail_(0), mask_(capacity-1), capacity_(capacity), storage_(capacity) {
        // capacity is required to be a power of two due to the bitmask enabling efficient modulo operation
        assert((capacity & (capacity - 1)) == 0 && "capacity must be a power of two");
    }

bool LockFreeQueue::push(TelemetryPacket packet) {
    const std::size_t slot = head_.fetch_add(1, std::memory_order_relaxed);
    if (slot - tail_.load(std::memory_order_acquire) >= capacity_) {
        head_.fetch_sub(1, std::memory_order_relaxed);
        return false; // queue is full
    }
    storage_[slot & mask_] = packet;
    return true;
}

std::optional<TelemetryPacket> LockFreeQueue::pop() {
    if (tail_.load() < head_.load()) {
        TelemetryPacket packet = storage_[tail_ & mask_];
        tail_.fetch_add(1, std::memory_order_release);
        return packet;
    } 
    return std::nullopt;
    
}


}