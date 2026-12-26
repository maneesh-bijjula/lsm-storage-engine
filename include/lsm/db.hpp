#pragma once

#include <array>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "lsm/sstable.hpp"
#include "lsm/wal.hpp"

namespace lsm {

struct DBOptions {
    size_t memtable_flush_bytes = 256 * 1024;  // 256 KB default for snappy demo/tests.
    size_t l0_compaction_trigger = 4;          // Compact L0 -> L1 once 4 SSTables accumulate.
    size_t max_sst_bytes = 512 * 1024;         // Target SSTable file size on compacted levels.
    uint32_t bloom_bits_per_key = 10;          // ~0.8% FP rate.
    bool sync_wal = false;                     // fsync every write when true.
    bool use_bloom_filters = true;
};

struct DBStats {
    size_t memtable_entries = 0;
    size_t memtable_bytes = 0;
    std::array<size_t, 3> level_files{};
    std::array<uint64_t, 3> level_bytes{};
    uint64_t total_sst_bytes = 0;
    uint64_t logical_flushed_writes = 0;
    uint64_t compactions_run = 0;
    uint64_t wal_replayed_records = 0;
    uint64_t wal_corrupted_tail_bytes = 0;
    ReadMetrics reads;
};

// Thread-safe embedded LSM-Tree key-value storage engine.
// Write path: WAL (CRC32) -> SkipList MemTable -> Flush to L0 SSTable -> Leveled Compaction (L0 -> L1 -> L2).
// Read path:  MemTable -> L0 (newest first) -> L1 -> L2 (non-overlapping binary search + Bloom filters).
class LSMDB {
public:
    static constexpr int kNumLevels = 3;

    static std::unique_ptr<LSMDB> open(const std::filesystem::path& dir, DBOptions options = {});
    ~LSMDB() = default;

    LSMDB(const LSMDB&) = delete;
    LSMDB& operator=(const LSMDB&) = delete;

    void put(std::string_view key, std::string_view value);
    void del(std::string_view key);
    std::optional<std::string> get(std::string_view key) const;
    std::vector<std::pair<std::string, std::string>> scan(std::string_view start_key, std::string_view end_key = "") const;

    void flush();
    void compact_all();
    DBStats stats() const;

    void set_use_bloom_filters(bool enabled);

private:
    explicit LSMDB(std::filesystem::path dir, DBOptions options);

    void recover();
    void load_manifest();
    void save_manifest_locked() const;
    void flush_locked();
    void maybe_compact_locked();
    void compact_level_locked(int src_level);
    std::filesystem::path sst_path(uint64_t id) const;

    std::filesystem::path dir_;
    DBOptions opts_;
    mutable std::shared_mutex mu_;

    std::unique_ptr<WriteAheadLog> wal_;
    SkipList memtable_;
    uint64_t next_sst_id_ = 1;
    std::array<std::vector<std::shared_ptr<SSTable>>, kNumLevels> levels_;

    uint64_t logical_flushed_writes_ = 0;
    uint64_t compactions_run_ = 0;
    uint64_t wal_replayed_records_ = 0;
    uint64_t wal_corrupted_tail_bytes_ = 0;
    mutable std::mutex metrics_mu_;
    mutable ReadMetrics read_metrics_;
};

}  // namespace lsm
