#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "lsm/bloom.hpp"
#include "lsm/skiplist.hpp"

namespace lsm {

struct SSTableRecord {
    std::string key;
    std::string value;
    bool tombstone = false;
};

struct BlockIndexEntry {
    std::string max_key;
    uint64_t offset = 0;
    uint32_t size = 0;
};

struct ReadMetrics {
    uint64_t bloom_checked = 0;
    uint64_t bloom_skipped = 0;
    uint64_t blocks_read = 0;
};

// Immutable Sorted String Table (SSTable) with 4KB CRC-checked data blocks,
// sparse block index (binary-searched), and embedded serialized Bloom filter.
class SSTable {
public:
    static constexpr uint64_t kMagic = 0x4C534D5441424C31ULL;  // "LSMTABL1"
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

    // Returns found=true when key exists in this SSTable (tombstone may be true).
    bool get(std::string_view key, ValueEntry& out, bool use_bloom, ReadMetrics* metrics) const;

    // Reads all records from the table in sorted key order (used during compaction & scans).
    std::vector<SSTableRecord> read_all() const;

    // Reads records with key in [start_key, end_key) (empty end_key = unbounded).
    std::vector<SSTableRecord> scan(std::string_view start_key, std::string_view end_key) const;

    uint64_t id() const { return id_; }
    int level() const { return level_; }
    void set_level(int lvl) { level_ = lvl; }
    const std::filesystem::path& path() const { return path_; }
    const std::string& min_key() const { return min_key_; }
    const std::string& max_key() const { return max_key_; }
    uint64_t file_size() const { return file_size_; }
    uint64_t entry_count() const { return entry_count_; }

private:
    std::vector<SSTableRecord> read_block(const BlockIndexEntry& idx) const;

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
