#include "zcpy/segment.hpp"
#include "zcpy_bridge/lib.h"




namespace zcpy {
    Segment::Segment(std::unique_ptr<MemTable> table) {
        table_ = std::move(table);
    }
    std::size_t Segment::size() const noexcept {
            return table_->size();
        }
    std::span<const TelemetryPacket> Segment::committed_view() const noexcept {
        return table_->committed_view();
    }
    std::span<const TelemetryPacket> Segment::query(uint64_t start_ns, uint64_t end_ns) const noexcept {
        return table_->query(start_ns, end_ns);
    }
    
}