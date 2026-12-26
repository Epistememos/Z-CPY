#pragma once

#include <string>
#include <cstdint>
#include <cstddef>
#include <mutex>
#include <memory>
#include <vector>

#include "zcpy/memtable.hpp"
#include "zcpy/segment.hpp"


namespace zcpy {
    class Ingester {
    public:
        Ingester(const std::string& filename, std::size_t capacity, const uint32_t stream_id);
        bool emplace(uint64_t timestamp_ns, double value);
        std::size_t ingest();  
        [[nodiscard]] std::size_t committed() const { return table_->size(); }
        [[nodiscard]] bool nearFull() const ;
        void flush();
        [[nodiscard]] std::size_t total_committed() const ;
    private:
        std::unique_ptr<MemTable> table_;
        uint32_t stream_id_;
        std::size_t ingested_count_;
        std::mutex ingest_mutex_;
        std::vector<Segment> segments_;
        std::size_t capacity_;
        std::string filename_;
        std::size_t counter_ = 0;
    };
}