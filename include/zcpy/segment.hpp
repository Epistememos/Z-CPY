#pragma once

#include <span>
#include <cstdint>
#include <memory>

#include "zcpy/memtable.hpp"

namespace zcpy {
    struct TelemetryPacket;

    class Segment {
        public:
        Segment(std::unique_ptr<MemTable> table_);
        [[nodiscard]] std::size_t size() const noexcept;
        [[nodiscard]] std::span<const TelemetryPacket> committed_view() const noexcept;
        [[nodiscard]] std::span<const TelemetryPacket> query(uint64_t start_ns, uint64_t end_ns) const noexcept;
        private:
        std::unique_ptr<MemTable> table_;
    };
}