#pragma once

#include <array>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "lsm/iterator.hpp"
#include "lsm/sstable.hpp"
#include "lsm/wal.hpp"
#include "lsm/write_batch.hpp"

namespace lsm {

class LSMDB;

// Lightweight RAII MVCC point-in-time snapshot handle.
// Prevents compaction from discarding versions/tombstones visible at seq_.
class Snapshot {
public:
    Snapshot() = default;
    ~Snapshot();

    Snapshot(const Snapshot&) = delete;
    Snapshot& operator=(const Snapshot&) = delete;
    Snapshot(Snapshot&& other) noexcept;
    Snapshot& operator=(Snapshot&& other) noexcept;

    uint64_t seq() const { return seq_; }
    bool valid() const { return db_ != nullptr; }

private:
    friend class LSMDB;
    Snapshot(LSMDB* db, uint64_t seq) : db_(db), seq_(seq) {}

    LSMDB* db_ = nullptr;
    uint64_t seq_ = 0;
};

struct DBOptions {
    size_t memtable_flush_bytes = 256 * 1024;
    size_t l0_compaction_trigger = 4;
    size_t max_sst_bytes = 512 * 1024;
    size_t block_cache_bytes = 4 * 1024 * 1024;
    uint32_t bloom_bits_per_key = 10;
    bool sync_wal = false;
    bool use_bloom_filters = true;
    bool use_block_cache = true;
    bool async_flush = true;  // Rotate to immutable MemTable & flush on background thread.
};

struct DBStats {
    size_t memtable_entries = 0;
    size_t memtable_bytes = 0;
    bool imm_memtable_pending = false;
    uint64_t current_seq = 0;
    size_t active_snapshots = 0;
    std::array<size_t, 3> level_files{};
    std::array<uint64_t, 3> level_bytes{};
    uint64_t total_sst_bytes = 0;
    uint64_t logical_flushed_writes = 0;
    uint64_t compactions_run = 0;
    uint64_t bg_flushes = 0;
    uint64_t wal_replayed_records = 0;
    uint64_t wal_corrupted_tail_bytes = 0;
    ReadMetrics reads;
    BlockCacheStats block_cache;
};

// Thread-safe embedded LSM-Tree storage engine with:
//   - CRC32 Write-Ahead Log, WAL rotation (wal.imm.log) & atomic WriteBatch commits
//   - Immutable MemTable + dedicated background flush/compaction thread
//   - MVCC sequence numbers, RAII Snapshots & streaming lazy DBIterator
//   - Prefix-compressed Bloom-filtered SSTables with pread() & shared LRU BlockCache
//   - Snapshot-safe K-way merge leveled compaction (L0 -> L1 -> L2) & atomic MANIFEST
class LSMDB {
public:
    static constexpr int kNumLevels = 3;

    static std::unique_ptr<LSMDB> open(const std::filesystem::path& dir, DBOptions options = {});
    ~LSMDB();

    LSMDB(const LSMDB&) = delete;
    LSMDB& operator=(const LSMDB&) = delete;

    void put(std::string_view key, std::string_view value);
    void del(std::string_view key);
    void write(const WriteBatch& batch);

    Snapshot snapshot();
    std::optional<std::string> get(std::string_view key, const Snapshot* snap = nullptr) const;
    DBIterator new_iterator(
        std::string_view start_key = "",
        std::string_view end_key = "",
        const Snapshot* snap = nullptr) const;
    std::vector<std::pair<std::string, std::string>> scan(
        std::string_view start_key,
        std::string_view end_key = "",
        const Snapshot* snap = nullptr) const;

    void flush();
    void compact_all();
    DBStats stats() const;

    void set_use_bloom_filters(bool enabled);
    void set_use_block_cache(bool enabled);

private:
    friend class Snapshot;

    explicit LSMDB(std::filesystem::path dir, DBOptions options);
    void release_snapshot(uint64_t seq);
    uint64_t oldest_snapshot_seq_locked() const;

    void recover();
    void load_manifest();
    void save_manifest_locked() const;
    void maybe_schedule_flush_locked(std::unique_lock<std::shared_mutex>& lock);
    void background_loop();
    void flush_imm_memtable();
    void flush_sync_locked();
    void maybe_compact_bg();
    void compact_level(int src_level);
    std::filesystem::path sst_path(uint64_t id) const;

    std::filesystem::path dir_;
    DBOptions opts_;
    mutable std::shared_mutex mu_;

    std::unique_ptr<WriteAheadLog> wal_;
    std::unique_ptr<SkipList> memtable_;
    std::unique_ptr<SkipList> imm_memtable_;
    uint64_t next_sst_id_ = 1;
    uint64_t next_seq_ = 1;
    std::array<std::vector<std::shared_ptr<SSTable>>, kNumLevels> levels_;
    std::map<uint64_t, size_t> active_snapshots_;
    mutable BlockCacheType block_cache_;

    // Background worker coordination (strict lock order: compact_mu_ / bg_mu_ -> mu_).
    std::mutex compact_mu_;
    std::mutex bg_mu_;
    std::condition_variable cv_work_;
    std::condition_variable cv_done_;
    bool stopping_ = false;
    bool bg_compact_pending_ = false;
    std::thread bg_worker_;

    uint64_t logical_flushed_writes_ = 0;
    uint64_t compactions_run_ = 0;
    uint64_t bg_flushes_ = 0;
    uint64_t wal_replayed_records_ = 0;
    uint64_t wal_corrupted_tail_bytes_ = 0;
    mutable std::mutex metrics_mu_;
    mutable ReadMetrics read_metrics_;
};

}  // namespace lsm
