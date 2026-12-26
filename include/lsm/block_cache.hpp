#pragma once

#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

namespace lsm {

struct SSTableRecord;

struct BlockCacheKey {
    uint64_t table_id = 0;
    uint64_t block_offset = 0;

    bool operator==(const BlockCacheKey& o) const {
        return table_id == o.table_id && block_offset == o.block_offset;
    }
};

struct BlockCacheKeyHash {
    size_t operator()(const BlockCacheKey& k) const {
        uint64_t h = k.table_id * 0x9E3779B97F4A7C15ULL;
        h ^= k.block_offset + 0x517CC1B727220A95ULL + (h << 6) + (h >> 2);
        return static_cast<size_t>(h);
    }
};

struct BlockCacheStats {
    uint64_t hits = 0;
    uint64_t misses = 0;
    uint64_t evictions = 0;
    size_t entries = 0;
    size_t used_bytes = 0;
    size_t capacity_bytes = 0;
};

// Thread-safe fixed-byte-capacity LRU cache of decoded SSTable data blocks.
template <typename RecordVec>
class BlockCache {
public:
    explicit BlockCache(size_t capacity_bytes = 4 * 1024 * 1024)
        : capacity_bytes_(capacity_bytes) {}

    std::shared_ptr<const RecordVec> get(uint64_t table_id, uint64_t block_offset) {
        if (capacity_bytes_ == 0) return nullptr;
        const BlockCacheKey key{table_id, block_offset};
        std::lock_guard lock(mu_);
        auto it = map_.find(key);
        if (it == map_.end()) {
            ++misses_;
            return nullptr;
        }
        ++hits_;
        lru_.splice(lru_.begin(), lru_, it->second);
        return it->second->value;
    }

    void put(uint64_t table_id, uint64_t block_offset, std::shared_ptr<const RecordVec> value, size_t byte_size) {
        if (capacity_bytes_ == 0 || byte_size == 0 || byte_size > capacity_bytes_) return;
        const BlockCacheKey key{table_id, block_offset};
        std::lock_guard lock(mu_);
        if (auto it = map_.find(key); it != map_.end()) {
            used_bytes_ -= it->second->bytes;
            it->second->value = std::move(value);
            it->second->bytes = byte_size;
            used_bytes_ += byte_size;
            lru_.splice(lru_.begin(), lru_, it->second);
            evict_locked();
            return;
        }
        lru_.push_front(Node{key, std::move(value), byte_size});
        map_[key] = lru_.begin();
        used_bytes_ += byte_size;
        evict_locked();
    }

    void clear() {
        std::lock_guard lock(mu_);
        lru_.clear();
        map_.clear();
        used_bytes_ = 0;
    }

    BlockCacheStats stats() const {
        std::lock_guard lock(mu_);
        return BlockCacheStats{
            hits_,
            misses_,
            evictions_,
            lru_.size(),
            used_bytes_,
            capacity_bytes_,
        };
    }

private:
    struct Node {
        BlockCacheKey key;
        std::shared_ptr<const RecordVec> value;
        size_t bytes = 0;
    };

    void evict_locked() {
        while (used_bytes_ > capacity_bytes_ && !lru_.empty()) {
            auto& back = lru_.back();
            used_bytes_ -= back.bytes;
            map_.erase(back.key);
            lru_.pop_back();
            ++evictions_;
        }
    }

    size_t capacity_bytes_ = 0;
    mutable std::mutex mu_;
    std::list<Node> lru_;
    std::unordered_map<BlockCacheKey, typename std::list<Node>::iterator, BlockCacheKeyHash> map_;
    size_t used_bytes_ = 0;
    uint64_t hits_ = 0;
    uint64_t misses_ = 0;
    uint64_t evictions_ = 0;
};

}  // namespace lsm
