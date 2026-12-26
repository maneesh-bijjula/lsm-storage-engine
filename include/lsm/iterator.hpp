#pragma once

#include <memory>
#include <queue>
#include <string>
#include <string_view>
#include <vector>

#include "lsm/sstable.hpp"

namespace lsm {

// Streaming lazy K-way merge MVCC iterator over MemTable snapshots and SSTables.
// Decodes only one 4KB block per SSTable at a time so early-stop queries (e.g., LIMIT 100)
// avoid scanning or materializing the full key range in memory.
class DBIterator {
public:
    DBIterator(
        uint64_t read_seq,
        std::string start_key,
        std::string end_key,
        std::vector<SSTableRecord> mem_entries,
        std::vector<std::shared_ptr<SSTable>> tables,
        BlockCacheType* block_cache)
        : read_seq_(read_seq),
          start_key_(std::move(start_key)),
          end_key_(std::move(end_key)),
          block_cache_(block_cache) {
        if (!mem_entries.empty()) {
            sources_.push_back(Source{});
            auto& src = sources_.back();
            src.is_mem = true;
            src.cur_block = std::make_shared<std::vector<SSTableRecord>>(std::move(mem_entries));
            advance_source_to_start(sources_.size() - 1);
        }
        for (auto& tbl : tables) {
            if (!end_key_.empty() && tbl->min_key() >= end_key_) continue;
            if (!start_key_.empty() && tbl->max_key() < start_key_) continue;
            sources_.push_back(Source{});
            auto& src = sources_.back();
            src.table = std::move(tbl);
            src.next_block = src.table->find_block_for(start_key_);
            advance_source_to_start(sources_.size() - 1);
        }
        advance();
    }

    bool valid() const { return valid_; }
    std::string_view key() const { return cur_key_; }
    std::string_view value() const { return cur_val_; }

    void next() {
        if (!valid_) return;
        advance();
    }

private:
    struct Source {
        bool is_mem = false;
        std::shared_ptr<SSTable> table;
        size_t next_block = 0;
        std::shared_ptr<const std::vector<SSTableRecord>> cur_block;
        size_t cur_idx = 0;
    };

    struct HeapItem {
        size_t src_idx = 0;
        const SSTableRecord* rec = nullptr;
    };

    struct HeapCmp {
        bool operator()(const HeapItem& a, const HeapItem& b) const {
            if (a.rec->key != b.rec->key) return a.rec->key > b.rec->key;  // key ASC
            return a.rec->seq < b.rec->seq;                                // seq DESC
        }
    };

    bool load_next_record(size_t src_idx) {
        auto& src = sources_[src_idx];
        while (true) {
            if (src.cur_block != nullptr && src.cur_idx < src.cur_block->size()) {
                const auto& rec = (*src.cur_block)[src.cur_idx];
                if (!end_key_.empty() && rec.key >= end_key_) {
                    return false;
                }
                pq_.push(HeapItem{src_idx, &rec});
                return true;
            }
            if (src.is_mem || src.table == nullptr || src.next_block >= src.table->block_count()) {
                return false;
            }
            src.cur_block = src.table->read_block_at(src.next_block++, block_cache_);
            src.cur_idx = 0;
        }
    }

    void advance_source_to_start(size_t src_idx) {
        auto& src = sources_[src_idx];
        while (true) {
            if (src.cur_block == nullptr || src.cur_idx >= src.cur_block->size()) {
                if (src.is_mem || src.table == nullptr || src.next_block >= src.table->block_count()) {
                    return;
                }
                src.cur_block = src.table->read_block_at(src.next_block++, block_cache_);
                src.cur_idx = 0;
            }
            while (src.cur_idx < src.cur_block->size() &&
                   !start_key_.empty() && (*src.cur_block)[src.cur_idx].key < start_key_) {
                ++src.cur_idx;
            }
            if (src.cur_idx < src.cur_block->size()) {
                load_next_record(src_idx);
                return;
            }
        }
    }

    void advance() {
        valid_ = false;
        while (!pq_.empty()) {
            HeapItem item = pq_.top();
            pq_.pop();
            const SSTableRecord rec = *item.rec;

            auto& src = sources_[item.src_idx];
            ++src.cur_idx;
            load_next_record(item.src_idx);

            if (rec.seq > read_seq_) {
                continue;  // Invisible future version.
            }
            if (has_last_key_ && rec.key == last_key_) {
                continue;  // Shadowed older version of the same key.
            }
            has_last_key_ = true;
            last_key_ = rec.key;
            if (rec.tombstone) {
                continue;
            }
            cur_key_ = rec.key;
            cur_val_ = rec.value;
            valid_ = true;
            return;
        }
    }

    uint64_t read_seq_ = 0;
    std::string start_key_;
    std::string end_key_;
    BlockCacheType* block_cache_ = nullptr;
    std::vector<Source> sources_;
    std::priority_queue<HeapItem, std::vector<HeapItem>, HeapCmp> pq_;
    bool valid_ = false;
    bool has_last_key_ = false;
    std::string last_key_;
    std::string cur_key_;
    std::string cur_val_;
};

}  // namespace lsm
