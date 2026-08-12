#include "zcpy/queue.hpp"
#include "zcpy_bridge/lib.h"

namespace zcpy {

LockFreeQueue::LockFreeQueue(std::size_t capacity)
    : head_(0), tail_(0), storage_(capacity) {}

bool LockFreeQueue::push(TelemetryPacket packet) {
    const std::size_t slot = head_.fetch_add(1, std::memory_order_relaxed);
    if (slot >= storage_.size()) {
        head_.fetch_sub(1, std::memory_order_relaxed);
        return false;
    }
    storage_[slot] = packet;
    return true;
}

std::optional<TelemetryPacket> LockFreeQueue::pop() {
    if (tail_.load() < head_.load()) {
        TelemetryPacket packet = storage_[tail_.load()];
        tail_.fetch_add(1, std::memory_order_relaxed);
        return packet;
    } 
    return std::nullopt;
    
}


}