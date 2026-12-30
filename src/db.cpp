#include "lsm/db.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <fstream>
#include <limits>
#include <map>
#include <mutex>
#include <queue>
#include <sstream>
#include <stdexcept>

namespace lsm {
namespace {

struct MergeItem {
    std::string key;
    std::string value;
    uint64_t seq = 0;
    bool tombstone = false;
    size_t table_idx = 0;
    size_t entry_idx = 0;
};

struct MergeCmp {
    bool operator()(const MergeItem& a, const MergeItem& b) const {
        if (a.key != b.key) return a.key > b.key;
        return a.seq < b.seq;
    }
};

std::vector<SSTableRecord> to_sstable_records(const SkipList& sl) {
    auto snap = sl.entries();
    std::vector<SSTableRecord> recs;
    recs.reserve(snap.size());
    for (auto& e : snap) {
        recs.push_back(SSTableRecord{std::move(e.key), std::move(e.value), e.seq, e.tombstone});
    }
    return recs;
}

}  // namespace

Snapshot::~Snapshot() {
    if (db_ != nullptr) {
        db_->release_snapshot(seq_);
        db_ = nullptr;
    }
}

Snapshot::Snapshot(Snapshot&& other) noexcept : db_(other.db_), seq_(other.seq_) {
    other.db_ = nullptr;
    other.seq_ = 0;
}

Snapshot& Snapshot::operator=(Snapshot&& other) noexcept {
    if (this != &other) {
        if (db_ != nullptr) {
            db_->release_snapshot(seq_);
        }
        db_ = other.db_;
        seq_ = other.seq_;
        other.db_ = nullptr;
        other.seq_ = 0;
    }
    return *this;
}

std::unique_ptr<LSMDB> LSMDB::open(const std::filesystem::path& dir, DBOptions options) {
    auto db = std::unique_ptr<LSMDB>(new LSMDB(dir, options));
    db->recover();
    if (db->opts_.async_flush) {
        db->bg_worker_ = std::thread([ptr = db.get()] { ptr->background_loop(); });
    }
    return db;
}

LSMDB::LSMDB(std::filesystem::path dir, DBOptions options)
    : dir_(std::move(dir)),
      opts_(options),
      memtable_(std::make_unique<SkipList>()),
      block_cache_(options.block_cache_bytes) {
    std::filesystem::create_directories(dir_ / "sst");
}

LSMDB::~LSMDB() {
    if (bg_worker_.joinable()) {
        {
            std::lock_guard bl(bg_mu_);
            stopping_ = true;
            cv_work_.notify_all();
        }
        bg_worker_.join();
    }
}

std::filesystem::path LSMDB::sst_path(uint64_t id) const {
    return dir_ / "sst" / (std::to_string(id) + ".sst");
}

Snapshot LSMDB::snapshot() {
    std::unique_lock lock(mu_);
    const uint64_t snap_seq = next_seq_ - 1;
    ++active_snapshots_[snap_seq];
    return Snapshot(this, snap_seq);
}

void LSMDB::release_snapshot(uint64_t seq) {
    std::unique_lock lock(mu_);
    auto it = active_snapshots_.find(seq);
    if (it == active_snapshots_.end()) return;
    if (--it->second == 0) {
        active_snapshots_.erase(it);
    }
}

uint64_t LSMDB::oldest_snapshot_seq_locked() const {
    if (active_snapshots_.empty()) {
        return std::numeric_limits<uint64_t>::max();
    }
    return active_snapshots_.begin()->first;
}

void LSMDB::recover() {
    load_manifest();
    const auto wal_imm_path = dir_ / "wal.imm.log";
    const auto wal_path = dir_ / "wal.log";

    auto apply = [this](WalOp op, uint64_t seq, std::string_view k, std::string_view v) {
        if (op == WalOp::kPut) {
            memtable_->put(k, v, seq, false);
        } else if (op == WalOp::kDelete) {
            memtable_->put(k, "", seq, true);
        }
    };

    // Replay rotated immutable WAL first (older writes) if a crash occurred during bg flush.
    uint64_t total_ops = 0;
    uint64_t total_corrupt = 0;
    uint64_t max_seq = 0;

    if (std::filesystem::exists(wal_imm_path)) {
        const auto imm_replay = WriteAheadLog::replay(wal_imm_path, apply);
        total_ops += imm_replay.ops_replayed;
        total_corrupt += imm_replay.corrupted_tail_bytes;
        max_seq = std::max(max_seq, imm_replay.max_seq);
    }
    const auto replay = WriteAheadLog::replay(wal_path, apply);
    total_ops += replay.ops_replayed;
    total_corrupt += replay.corrupted_tail_bytes;
    max_seq = std::max(max_seq, replay.max_seq);

    wal_replayed_records_ = total_ops;
    wal_corrupted_tail_bytes_ = total_corrupt;
    if (max_seq >= next_seq_) {
        next_seq_ = max_seq + 1;
    }

    wal_ = std::make_unique<WriteAheadLog>(wal_path, opts_.sync_wal);
    if (wal_corrupted_tail_bytes_ > 0 || std::filesystem::exists(wal_imm_path)) {
        // Rewrite clean consolidated WAL and drop obsolete wal.imm.log.
        wal_->reset();
        for (const auto& e : memtable_->entries()) {
            wal_->append(e.tombstone ? WalOp::kDelete : WalOp::kPut, e.seq, e.key, e.value);
        }
        wal_->sync();
        if (std::filesystem::exists(wal_imm_path)) {
            std::filesystem::remove(wal_imm_path);
        }
        WriteAheadLog::fsync_directory(dir_);
    }
}

void LSMDB::load_manifest() {
    const auto mpath = dir_ / "MANIFEST";
    if (!std::filesystem::exists(mpath)) {
        return;
    }
    std::ifstream in(mpath);
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) continue;
        std::istringstream iss(line);
        std::string tag;
        iss >> tag;
        if (tag == "NEXT") {
            iss >> next_sst_id_;
        } else if (tag == "SEQ") {
            uint64_t s = 1;
            iss >> s;
            next_seq_ = std::max(next_seq_, s);
        } else if (tag == "SST") {
            int lvl = 0;
            uint64_t id = 0;
            iss >> lvl >> id;
            if (lvl >= 0 && lvl < kNumLevels && std::filesystem::exists(sst_path(id))) {
                levels_[lvl].push_back(SSTable::open(sst_path(id), id, lvl));
                next_sst_id_ = std::max(next_sst_id_, id + 1);
            }
        }
    }
    std::sort(levels_[0].begin(), levels_[0].end(),
              [](const auto& a, const auto& b) { return a->id() > b->id(); });
    for (int lvl = 1; lvl < kNumLevels; ++lvl) {
        std::sort(levels_[lvl].begin(), levels_[lvl].end(),
                  [](const auto& a, const auto& b) { return a->min_key() < b->min_key(); });
    }
}

void LSMDB::save_manifest_locked() const {
    const auto mpath = dir_ / "MANIFEST";
    const auto tmp = dir_ / "MANIFEST.tmp";
    std::ofstream out(tmp, std::ios::trunc);
    out << "NEXT " << next_sst_id_ << "\n";
    out << "SEQ " << next_seq_ << "\n";
    for (int lvl = 0; lvl < kNumLevels; ++lvl) {
        for (const auto& t : levels_[lvl]) {
            out << "SST " << lvl << " " << t->id() << "\n";
        }
    }
    out.flush();
    if (!out) {
        out.close();
        std::filesystem::remove(tmp);
        throw std::runtime_error("MANIFEST flush failed");
    }
    out.close();

    const int fd = ::open(tmp.c_str(), O_RDONLY);
    if (fd >= 0) {
        if (::fsync(fd) != 0) {
            ::close(fd);
            std::filesystem::remove(tmp);
            throw std::runtime_error("MANIFEST fsync failed");
        }
        ::close(fd);
    }
    std::filesystem::rename(tmp, mpath);
    WriteAheadLog::fsync_directory(dir_);
}

void LSMDB::maybe_schedule_flush_locked(std::unique_lock<std::shared_mutex>& lock) {
    if (memtable_->approx_bytes() < opts_.memtable_flush_bytes) {
        return;
    }
    if (!opts_.async_flush) {
        flush_sync_locked();
        return;
    }

    // Backpressure: if a previous immutable MemTable is still flushing, wait for it to clear.
    while (imm_memtable_ != nullptr) {
        lock.unlock();
        {
            std::unique_lock bl(bg_mu_);
            cv_done_.wait(bl, [this] {
                std::shared_lock rl(mu_);
                return imm_memtable_ == nullptr || stopping_;
            });
        }
        lock.lock();
        if (memtable_->approx_bytes() < opts_.memtable_flush_bytes) {
            return;
        }
    }

    // Rotate active WAL -> wal.imm.log and swap active MemTable -> imm_memtable_ in O(1).
    const auto wal_path = dir_ / "wal.log";
    const auto wal_imm_path = dir_ / "wal.imm.log";
    if (opts_.sync_wal) {
        wal_->sync();
    }
    wal_.reset();
    std::filesystem::rename(wal_path, wal_imm_path);
    if (opts_.sync_wal) {
        WriteAheadLog::fsync_directory(dir_);
    }
    wal_ = std::make_unique<WriteAheadLog>(wal_path, opts_.sync_wal);

    imm_memtable_ = std::move(memtable_);
    memtable_ = std::make_unique<SkipList>();

    lock.unlock();
    {
        std::lock_guard bl(bg_mu_);
        bg_compact_pending_ = true;
        cv_work_.notify_one();
    }
    lock.lock();
}

void LSMDB::background_loop() {
    while (true) {
        {
            std::unique_lock bl(bg_mu_);
            cv_work_.wait(bl, [this] {
                if (stopping_ || bg_compact_pending_) return true;
                std::shared_lock rl(mu_);
                return imm_memtable_ != nullptr;
            });
            if (stopping_) {
                bl.unlock();
                // Drain any pending immutable MemTable cleanly on shutdown.
                flush_imm_memtable();
                return;
            }
            bg_compact_pending_ = false;
        }
        flush_imm_memtable();
        maybe_compact_bg();
    }
}

void LSMDB::flush_imm_memtable() {
    std::lock_guard cl(compact_mu_);
    std::vector<SSTableRecord> recs;
    uint64_t id = 0;
    {
        std::unique_lock lock(mu_);
        if (imm_memtable_ == nullptr) {
            return;
        }
        recs = to_sstable_records(*imm_memtable_);
        id = next_sst_id_++;
    }
    if (recs.empty()) {
        std::unique_lock lock(mu_);
        imm_memtable_.reset();
        const auto wal_imm_path = dir_ / "wal.imm.log";
        if (std::filesystem::exists(wal_imm_path)) {
            std::filesystem::remove(wal_imm_path);
        }
        cv_done_.notify_all();
        return;
    }

    // Write SSTable file and fsync completely outside the foreground lock!
    const auto path = sst_path(id);
    SSTable::write_from_entries(path, recs, opts_.bloom_bits_per_key);
    auto tbl = SSTable::open(path, id, 0);

    {
        std::unique_lock lock(mu_);
        levels_[0].insert(levels_[0].begin(), std::move(tbl));
        logical_flushed_writes_ += recs.size();
        ++bg_flushes_;
        imm_memtable_.reset();
        save_manifest_locked();
        const auto wal_imm_path = dir_ / "wal.imm.log";
        if (std::filesystem::exists(wal_imm_path)) {
            std::filesystem::remove(wal_imm_path);
            WriteAheadLog::fsync_directory(dir_);
        }
    }
    {
        std::lock_guard bl(bg_mu_);
        cv_done_.notify_all();
    }
}

void LSMDB::put(std::string_view key, std::string_view value) {
    std::unique_lock lock(mu_);
    const uint64_t seq = next_seq_++;
    wal_->append(WalOp::kPut, seq, key, value);
    memtable_->put(key, value, seq, false);
    maybe_schedule_flush_locked(lock);
}

void LSMDB::del(std::string_view key) {
    std::unique_lock lock(mu_);
    const uint64_t seq = next_seq_++;
    wal_->append(WalOp::kDelete, seq, key, "");
    memtable_->put(key, "", seq, true);
    maybe_schedule_flush_locked(lock);
}

void LSMDB::write(const WriteBatch& batch) {
    if (batch.empty()) return;
    std::unique_lock lock(mu_);
    const uint64_t base_seq = next_seq_;
    next_seq_ += static_cast<uint64_t>(batch.size());
    wal_->append_batch(base_seq, batch);
    uint64_t i = 0;
    for (const auto& entry : batch.entries()) {
        memtable_->put(entry.key, entry.value, base_seq + i, entry.is_delete);
        ++i;
    }
    maybe_schedule_flush_locked(lock);
}

std::optional<std::string> LSMDB::get(std::string_view key, const Snapshot* snap) const {
    std::shared_lock lock(mu_);
    const uint64_t read_seq = (snap != nullptr && snap->valid()) ? snap->seq() : (next_seq_ - 1);
    BlockCacheType* bc = opts_.use_block_cache ? &block_cache_ : nullptr;

    if (auto mem = memtable_->get(key, read_seq); mem.has_value()) {
        if (mem->tombstone) return std::nullopt;
        return mem->value;
    }
    if (imm_memtable_ != nullptr) {
        if (auto imm = imm_memtable_->get(key, read_seq); imm.has_value()) {
            if (imm->tombstone) return std::nullopt;
            return imm->value;
        }
    }

    ReadMetrics local;
    ValueEntry found;
    bool has_best = false;
    ValueEntry best;

    for (const auto& tbl : levels_[0]) {
        if (tbl->get(key, read_seq, found, opts_.use_bloom_filters, bc, &local)) {
            if (!has_best || found.seq > best.seq) {
                best = found;
                has_best = true;
            }
            if (snap == nullptr) break;
        }
    }

    if (!has_best) {
        for (int lvl = 1; lvl < kNumLevels; ++lvl) {
            const auto& vec = levels_[lvl];
            auto it = std::lower_bound(vec.begin(), vec.end(), key,
                                       [](const auto& tbl, std::string_view k) { return tbl->max_key() < k; });
            if (it != vec.end() && (*it)->min_key() <= key) {
                if ((*it)->get(key, read_seq, found, opts_.use_bloom_filters, bc, &local)) {
                    if (!has_best || found.seq > best.seq) {
                        best = found;
                        has_best = true;
                    }
                    break;
                }
            }
        }
    }

    {
        std::lock_guard ml(metrics_mu_);
        read_metrics_.bloom_checked += local.bloom_checked;
        read_metrics_.bloom_skipped += local.bloom_skipped;
        read_metrics_.blocks_read += local.blocks_read;
        read_metrics_.block_cache_hits += local.block_cache_hits;
    }

    if (!has_best || best.tombstone) {
        return std::nullopt;
    }
    return best.value;
}

DBIterator LSMDB::new_iterator(std::string_view start_key, std::string_view end_key, const Snapshot* snap) const {
    std::shared_lock lock(mu_);
    const uint64_t read_seq = (snap != nullptr && snap->valid()) ? snap->seq() : (next_seq_ - 1);
    BlockCacheType* bc = opts_.use_block_cache ? &block_cache_ : nullptr;

    // Collect MemTable (+ immutable MemTable if flushing) sorted entries.
    std::vector<SSTableRecord> mem_recs;
    auto append_mem = [&](const SkipList& sl) {
        for (const auto& e : sl.entries()) {
            if (!start_key.empty() && e.key < start_key) continue;
            if (!end_key.empty() && e.key >= end_key) break;
            mem_recs.push_back(SSTableRecord{e.key, e.value, e.seq, e.tombstone});
        }
    };
    append_mem(*memtable_);
    if (imm_memtable_ != nullptr) {
        append_mem(*imm_memtable_);
        // Merge-sort active + imm entries by (key ASC, seq DESC) so single mem source stays ordered.
        std::sort(mem_recs.begin(), mem_recs.end(), [](const SSTableRecord& a, const SSTableRecord& b) {
            if (a.key != b.key) return a.key < b.key;
            return a.seq > b.seq;
        });
    }

    std::vector<std::shared_ptr<SSTable>> tables;
    for (int lvl = 0; lvl < kNumLevels; ++lvl) {
        for (const auto& tbl : levels_[lvl]) {
            tables.push_back(tbl);
        }
    }

    return DBIterator(read_seq, std::string(start_key), std::string(end_key), std::move(mem_recs), std::move(tables), bc);
}

std::vector<std::pair<std::string, std::string>> LSMDB::scan(
    std::string_view start_key,
    std::string_view end_key,
    const Snapshot* snap) const {
    std::vector<std::pair<std::string, std::string>> out;
    auto it = new_iterator(start_key, end_key, snap);
    while (it.valid()) {
        out.emplace_back(std::string(it.key()), std::string(it.value()));
        it.next();
    }
    return out;
}

void LSMDB::flush() {
    if (opts_.async_flush) {
        flush_imm_memtable();
    }
    std::lock_guard cl(compact_mu_);
    std::unique_lock lock(mu_);
    flush_sync_locked();
}

void LSMDB::flush_sync_locked() {
    if (memtable_->empty()) {
        return;
    }
    auto recs = to_sstable_records(*memtable_);
    const uint64_t id = next_sst_id_++;
    const auto path = sst_path(id);
    SSTable::write_from_entries(path, recs, opts_.bloom_bits_per_key);
    auto tbl = SSTable::open(path, id, 0);
    levels_[0].insert(levels_[0].begin(), std::move(tbl));
    logical_flushed_writes_ += recs.size();

    save_manifest_locked();
    memtable_->clear();
    wal_->reset();
}

void LSMDB::compact_all() {
    flush();
    for (int lvl = 0; lvl < kNumLevels - 1; ++lvl) {
        compact_level(lvl);
    }
}

void LSMDB::maybe_compact_bg() {
    bool need_l0 = false;
    {
        std::shared_lock lock(mu_);
        need_l0 = (levels_[0].size() >= opts_.l0_compaction_trigger);
    }
    if (need_l0) {
        compact_level(0);
    }
    bool need_l1 = false;
    {
        std::shared_lock lock(mu_);
        need_l1 = (levels_[1].size() >= 4);
    }
    if (need_l1) {
        compact_level(1);
    }
}

void LSMDB::compact_level(int src_level) {
    const int dst_level = src_level + 1;
    if (dst_level >= kNumLevels) return;
    std::lock_guard cl(compact_mu_);

    std::vector<std::shared_ptr<SSTable>> src_tables;
    std::vector<std::shared_ptr<SSTable>> overlapping_dst;
    uint64_t oldest_snap = std::numeric_limits<uint64_t>::max();
    {
        std::shared_lock lock(mu_);
        if (levels_[src_level].empty()) {
            return;
        }
        src_tables = levels_[src_level];
        std::string min_k = src_tables.front()->min_key();
        std::string max_k = src_tables.front()->max_key();
        for (const auto& t : src_tables) {
            if (t->min_key() < min_k) min_k = t->min_key();
            if (t->max_key() > max_k) max_k = t->max_key();
        }
        for (const auto& t : levels_[dst_level]) {
            if (!(t->max_key() < min_k || t->min_key() > max_k)) {
                overlapping_dst.push_back(t);
            }
        }
        oldest_snap = oldest_snapshot_seq_locked();
    }

    // Read, merge, and write new SSTables completely outside mu_ so foreground traffic never stalls.
    std::vector<std::vector<SSTableRecord>> runs;
    runs.reserve(src_tables.size() + overlapping_dst.size());
    for (const auto& t : overlapping_dst) {
        runs.push_back(t->read_all());
    }
    for (const auto& t : src_tables) {
        runs.push_back(t->read_all());
    }

    std::priority_queue<MergeItem, std::vector<MergeItem>, MergeCmp> pq;
    for (size_t i = 0; i < runs.size(); ++i) {
        if (!runs[i].empty()) {
            const auto& first = runs[i][0];
            pq.push(MergeItem{first.key, first.value, first.seq, first.tombstone, i, 0});
        }
    }

    const bool drop_tombstones = (dst_level == kNumLevels - 1);
    std::vector<SSTableRecord> merged;
    std::string last_key;
    bool has_last = false;
    bool emitted_at_or_below_snap = false;

    while (!pq.empty()) {
        MergeItem cur = pq.top();
        pq.pop();
        if (cur.entry_idx + 1 < runs[cur.table_idx].size()) {
            const auto& nxt = runs[cur.table_idx][cur.entry_idx + 1];
            pq.push(MergeItem{nxt.key, nxt.value, nxt.seq, nxt.tombstone, cur.table_idx, cur.entry_idx + 1});
        }
        if (!has_last || cur.key != last_key) {
            has_last = true;
            last_key = cur.key;
            emitted_at_or_below_snap = false;
        }
        if (cur.seq <= oldest_snap) {
            if (emitted_at_or_below_snap) {
                continue;
            }
            emitted_at_or_below_snap = true;
            if (drop_tombstones && cur.tombstone && oldest_snap == std::numeric_limits<uint64_t>::max()) {
                continue;
            }
        }
        merged.push_back(SSTableRecord{std::move(cur.key), std::move(cur.value), cur.seq, cur.tombstone});
    }

    std::vector<std::shared_ptr<SSTable>> new_tables;
    std::vector<SSTableRecord> chunk;
    size_t chunk_bytes = 0;
    auto emit_chunk = [&] {
        if (chunk.empty()) return;
        uint64_t id = 0;
        {
            std::unique_lock lock(mu_);
            id = next_sst_id_++;
        }
        const auto p = sst_path(id);
        SSTable::write_from_entries(p, chunk, opts_.bloom_bits_per_key);
        new_tables.push_back(SSTable::open(p, id, dst_level));
        chunk.clear();
        chunk_bytes = 0;
    };
    for (auto& rec : merged) {
        chunk_bytes += rec.key.size() + rec.value.size() + 21;
        chunk.push_back(std::move(rec));
        if (chunk_bytes >= opts_.max_sst_bytes) {
            emit_chunk();
        }
    }
    emit_chunk();

    // Atomically swap only the compacted tables out and new_tables in (preserving any concurrently flushed L0 tables!).
    {
        std::unique_lock lock(mu_);
        auto is_in = [](const std::vector<std::shared_ptr<SSTable>>& set, const std::shared_ptr<SSTable>& x) {
            for (const auto& t : set) {
                if (t->id() == x->id()) return true;
            }
            return false;
        };

        std::vector<std::shared_ptr<SSTable>> remaining_src;
        for (const auto& t : levels_[src_level]) {
            if (!is_in(src_tables, t)) remaining_src.push_back(t);
        }
        levels_[src_level] = std::move(remaining_src);

        std::vector<std::shared_ptr<SSTable>> next_dst;
        for (const auto& t : levels_[dst_level]) {
            if (!is_in(overlapping_dst, t)) next_dst.push_back(t);
        }
        next_dst.insert(next_dst.end(), new_tables.begin(), new_tables.end());
        std::sort(next_dst.begin(), next_dst.end(),
                  [](const auto& a, const auto& b) { return a->min_key() < b->min_key(); });
        levels_[dst_level] = std::move(next_dst);
        ++compactions_run_;
        save_manifest_locked();
    }

    // Unlink obsolete SSTable files (safe on POSIX even if concurrent readers still hold open fds).
    for (const auto& t : src_tables) {
        std::filesystem::remove(t->path());
    }
    for (const auto& t : overlapping_dst) {
        std::filesystem::remove(t->path());
    }
}

DBStats LSMDB::stats() const {
    std::shared_lock lock(mu_);
    DBStats s;
    s.memtable_entries = memtable_->size();
    s.memtable_bytes = memtable_->approx_bytes();
    s.imm_memtable_pending = (imm_memtable_ != nullptr);
    s.current_seq = next_seq_ - 1;
    s.active_snapshots = active_snapshots_.size();
    for (int lvl = 0; lvl < kNumLevels; ++lvl) {
        s.level_files[lvl] = levels_[lvl].size();
        for (const auto& t : levels_[lvl]) {
            s.level_bytes[lvl] += t->file_size();
            s.total_sst_bytes += t->file_size();
        }
    }
    s.logical_flushed_writes = logical_flushed_writes_;
    s.compactions_run = compactions_run_;
    s.bg_flushes = bg_flushes_;
    s.wal_replayed_records = wal_replayed_records_;
    s.wal_corrupted_tail_bytes = wal_corrupted_tail_bytes_;
    {
        std::lock_guard ml(metrics_mu_);
        s.reads = read_metrics_;
    }
    s.block_cache = block_cache_.stats();
    return s;
}

void LSMDB::set_use_bloom_filters(bool enabled) {
    std::unique_lock lock(mu_);
    opts_.use_bloom_filters = enabled;
}

void LSMDB::set_use_block_cache(bool enabled) {
    std::unique_lock lock(mu_);
    opts_.use_block_cache = enabled;
}

}  // namespace lsm
