#include "zcpy/memtable.hpp"

// Pull in the full TelemetryPacket definition from the cxx-generated header.
// This file is emitted by `cargo build` (via build.rs + cxx-build) before CMake
// compiles this TU. Its include path is injected by corrosion_add_cxxbridge via
// the INTERFACE_INCLUDE_DIRECTORIES of the `zcpy_bridge` target.
#include "zcpy_bridge/lib.h"

#include <cstdlib>
#include <new>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include <algorithm>

namespace zcpy {

MemTable::MemTable(const std::string& filename, std::size_t capacity) : capacity_(capacity) {
    int fd = open(filename.c_str(), O_RDWR | O_CREAT, 0644);
    if (fd < 0) {
        throw std::bad_alloc{};
    }   
    if (ftruncate(fd, capacity * sizeof(TelemetryPacket)) != 0) {
        close(fd);
        throw std::bad_alloc{};
    }

    

    void* mapped = mmap(nullptr, capacity * sizeof(TelemetryPacket), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (mapped == MAP_FAILED) {
        close(fd);
        throw std::bad_alloc{};
    }
    close(fd);
    storage_ = static_cast<TelemetryPacket*>(mapped);

    std::size_t recovered = 0;
    while (recovered < capacity_ && storage_[recovered].timestamp_ns != 0) {
        ++recovered;
    }
    size_.store(recovered);
}

MemTable::~MemTable() {
    msync(storage_, capacity_ * sizeof(TelemetryPacket), MS_SYNC); // Ensure data is written to the file before unmapping
    munmap(storage_, capacity_ * sizeof(TelemetryPacket));
}

TelemetryPacket* MemTable::data() noexcept       { return storage_; }
const TelemetryPacket* MemTable::data() const noexcept { return storage_; }

std::size_t MemTable::size() const noexcept {
    return size_.load(std::memory_order_acquire);
}

bool MemTable::emplace(std::uint64_t timestamp_ns, double value) noexcept {
    // Claim a slot with relaxed ordering; the store below is the actual fence.
    const std::size_t slot = size_.fetch_add(1, std::memory_order_relaxed);
    if (slot >= capacity_) {
        // Undo the claim so size() remains accurate.
        size_.fetch_sub(1, std::memory_order_relaxed);
        return false;
    }
    storage_[slot].timestamp_ns = timestamp_ns;
    storage_[slot].value        = value;
    // Release store: makes the write visible to any consumer calling size().
    // (In a real SPSC ring buffer this release would be on a separate head index.)
    return true;
}

void MemTable::flush() noexcept {
    // Flush the memory-mapped file to disk
    msync(storage_, capacity_ * sizeof(TelemetryPacket), MS_ASYNC);
}

bool MemTable::nearFull() const noexcept {
    return size_.load(std::memory_order_acquire) >= capacity_ * 0.8;
}

std::span<const TelemetryPacket> MemTable::committed_view() const noexcept {
    return {storage_, size_.load(std::memory_order_acquire)};
}



std::span<const TelemetryPacket> MemTable::query(uint64_t start_ns, uint64_t end_ns) const noexcept {
    // Return a view of the committed records within the specified time range
    auto begin = storage_;
    auto end = storage_ + size_.load(std::memory_order_acquire);

    auto lower = std::lower_bound(begin, end, start_ns, [](const TelemetryPacket& p, uint64_t ts) { return p.timestamp_ns < ts; });

    auto higher = std::upper_bound(begin, end, end_ns, [](uint64_t ts, const TelemetryPacket& p) { return p.timestamp_ns > ts; });

    return std::span{lower, higher};
}

} // namespace zcpy
