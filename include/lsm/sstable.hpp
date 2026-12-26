#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "lsm/block_cache.hpp"
#include "lsm/bloom.hpp"
#include "lsm/skiplist.hpp"

namespace lsm {

struct SSTableRecord {
    std::string key;
    std::string value;
    uint64_t seq = 0;
    bool tombstone = false;
};

using BlockCacheType = BlockCache<std::vector<SSTableRecord>>;

struct BlockIndexEntry {
    std::string max_key;
    uint64_t offset = 0;
    uint32_t size = 0;
};

struct ReadMetrics {
    uint64_t bloom_checked = 0;
    uint64_t bloom_skipped = 0;
    uint64_t blocks_read = 0;
    uint64_t block_cache_hits = 0;
};

// Immutable Sorted String Table (LSMTABL2) with:
//   - Prefix-compressed 4KB CRC32-checked data blocks (sorted by key ASC, seq DESC)
//   - Binary-searched sparse block index
//   - Serialized Bloom filter block
//   - Cached read-only file descriptor using atomic pread()
//   - Optional shared LRU BlockCache of decoded blocks
class SSTable {
public:
    static constexpr uint64_t kMagic = 0x4C534D5441424C32ULL;  // "LSMTABL2"
    static constexpr size_t kTargetBlockBytes = 4096;

    static void write_from_entries(
        const std::filesystem::path& path,
        const std::vector<SSTableRecord>& sorted_entries,
        uint32_t bloom_bits_per_key = 10);

    static std::shared_ptr<SSTable> open(std::filesystem::path path, uint64_t id, int level);
    SSTable() = default;
    ~SSTable();

    SSTable(const SSTable&) = delete;
    SSTable& operator=(const SSTable&) = delete;

    // Returns found=true when a version of key with seq <= read_seq exists in this SSTable.
    bool get(
        std::string_view key,
        uint64_t read_seq,
        ValueEntry& out,
        bool use_bloom,
        BlockCacheType* block_cache,
        ReadMetrics* metrics) const;

    std::vector<SSTableRecord> read_all() const;
    std::vector<SSTableRecord> scan(std::string_view start_key, std::string_view end_key, BlockCacheType* block_cache = nullptr) const;

    // Lazy block-level accessors used by streaming MVCC Iterator.
    size_t block_count() const { return index_.size(); }
    size_t find_block_for(std::string_view start_key) const;
    std::shared_ptr<const std::vector<SSTableRecord>> read_block_at(size_t block_idx, BlockCacheType* block_cache = nullptr) const;

    uint64_t id() const { return id_; }
    int level() const { return level_; }
    void set_level(int lvl) { level_ = lvl; }
    const std::filesystem::path& path() const { return path_; }
    const std::string& min_key() const { return min_key_; }
    const std::string& max_key() const { return max_key_; }
    uint64_t file_size() const { return file_size_; }
    uint64_t entry_count() const { return entry_count_; }

private:
    std::shared_ptr<const std::vector<SSTableRecord>> read_block(
        const BlockIndexEntry& idx,
        BlockCacheType* block_cache,
        ReadMetrics* metrics) const;

    std::filesystem::path path_;
    int fd_ = -1;
    uint64_t id_ = 0;
    int level_ = 0;
    uint64_t file_size_ = 0;
    uint64_t entry_count_ = 0;
    std::string min_key_;
    std::string max_key_;
    std::vector<BlockIndexEntry> index_;
    BloomFilter bloom_;
};

}  // namespace lsm
