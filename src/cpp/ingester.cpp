#include "zcpy/ingester.hpp"
#include "zcpy_bridge/lib.h"


namespace zcpy {
    Ingester::Ingester(const std::string& filename, std::size_t capacity, const uint32_t stream_id) : table_(std::make_unique<MemTable>(filename, capacity)), stream_id_(stream_id), ingested_count_(table_->size()), capacity_(capacity), filename_(filename) {

    }
    
    bool  Ingester::emplace(uint64_t timestamp_ns, double value) {
        return table_->emplace(timestamp_ns, value);
    }

    std::size_t Ingester::ingest() {
        std::lock_guard<std::mutex> lock(ingest_mutex_);
        const auto view = table_->committed_view();
        const rust::Slice<const zcpy::TelemetryPacket> slice{view.data() + ingested_count_, view.size() - ingested_count_};
       
        const std::size_t accepted = zcpy::ingest_packets(stream_id_, slice);
        if (accepted > 0) {
            ingested_count_ = view.size();
        }
        return accepted;
    }

    bool Ingester::nearFull() const {
        return table_->nearFull();
    }

    void Ingester::flush() {
        Segment segment(std::move(table_));
        segments_.push_back(std::move(segment));
        counter_++;
        table_ = std::make_unique<MemTable>(filename_+"."+std::to_string(counter_), capacity_);
        ingested_count_ = 0;
    }

    std::size_t Ingester::total_committed() const {
        std::size_t total_committed_count = 0;
        for(const Segment &segment : segments_) {
            total_committed_count += segment.size();
        }
        total_committed_count += table_->size();
        return total_committed_count;
    }

    


}