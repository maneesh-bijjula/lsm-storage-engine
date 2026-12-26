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
        if (a.key != b.key) return a.key > b.key;  // Min-heap by key ASC.
        return a.seq < b.seq;                      // Max-heap by seq DESC.
    }
};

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
    return db;
}

LSMDB::LSMDB(std::filesystem::path dir, DBOptions options)
    : dir_(std::move(dir)), opts_(options), block_cache_(options.block_cache_bytes) {
    std::filesystem::create_directories(dir_ / "sst");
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
    const auto wal_path = dir_ / "wal.log";
    const auto replay = WriteAheadLog::replay(
        wal_path,
        [this](WalOp op, uint64_t seq, std::string_view k, std::string_view v) {
            if (op == WalOp::kPut) {
                memtable_.put(k, v, seq, false);
            } else if (op == WalOp::kDelete) {
                memtable_.put(k, "", seq, true);
            }
        });
    wal_replayed_records_ = replay.ops_replayed;
    wal_corrupted_tail_bytes_ = replay.corrupted_tail_bytes;
    if (replay.max_seq >= next_seq_) {
        next_seq_ = replay.max_seq + 1;
    }

    wal_ = std::make_unique<WriteAheadLog>(wal_path, opts_.sync_wal);
    if (wal_corrupted_tail_bytes_ > 0) {
        // Rewrite a clean WAL after discarding a torn/corrupted tail record.
        wal_->reset();
        for (const auto& e : memtable_.entries()) {
            wal_->append(e.tombstone ? WalOp::kDelete : WalOp::kPut, e.seq, e.key, e.value);
        }
        wal_->sync();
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
    out.close();

    const int fd = ::open(tmp.c_str(), O_RDONLY);
    if (fd >= 0) {
        (void)::fsync(fd);
        ::close(fd);
    }
    std::filesystem::rename(tmp, mpath);
    WriteAheadLog::fsync_directory(dir_);
}

void LSMDB::put(std::string_view key, std::string_view value) {
    std::unique_lock lock(mu_);
    const uint64_t seq = next_seq_++;
    wal_->append(WalOp::kPut, seq, key, value);
    memtable_.put(key, value, seq, false);
    if (memtable_.approx_bytes() >= opts_.memtable_flush_bytes) {
        flush_locked();
    }
}

void LSMDB::del(std::string_view key) {
    std::unique_lock lock(mu_);
    const uint64_t seq = next_seq_++;
    wal_->append(WalOp::kDelete, seq, key, "");
    memtable_.put(key, "", seq, true);
    if (memtable_.approx_bytes() >= opts_.memtable_flush_bytes) {
        flush_locked();
    }
}

void LSMDB::write(const WriteBatch& batch) {
    if (batch.empty()) return;
    std::unique_lock lock(mu_);
    const uint64_t base_seq = next_seq_;
    next_seq_ += static_cast<uint64_t>(batch.size());
    wal_->append_batch(base_seq, batch);
    uint64_t i = 0;
    for (const auto& entry : batch.entries()) {
        memtable_.put(entry.key, entry.value, base_seq + i, entry.is_delete);
        ++i;
    }
    if (memtable_.approx_bytes() >= opts_.memtable_flush_bytes) {
        flush_locked();
    }
}

std::optional<std::string> LSMDB::get(std::string_view key, const Snapshot* snap) const {
    std::shared_lock lock(mu_);
    const uint64_t read_seq = (snap != nullptr && snap->valid()) ? snap->seq() : (next_seq_ - 1);
    BlockCacheType* bc = opts_.use_block_cache ? &block_cache_ : nullptr;

    if (auto mem = memtable_.get(key, read_seq); mem.has_value()) {
        if (mem->tombstone) return std::nullopt;
        return mem->value;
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

std::vector<std::pair<std::string, std::string>> LSMDB::scan(
    std::string_view start_key,
    std::string_view end_key,
    const Snapshot* snap) const {
    std::shared_lock lock(mu_);
    const uint64_t read_seq = (snap != nullptr && snap->valid()) ? snap->seq() : (next_seq_ - 1);
    BlockCacheType* bc = opts_.use_block_cache ? &block_cache_ : nullptr;

    std::map<std::string, ValueEntry> best;
    auto consider = [&](std::string_view k, uint64_t seq, std::string_view v, bool tomb) {
        if (seq > read_seq) return;
        auto it = best.find(std::string(k));
        if (it == best.end() || seq > it->second.seq) {
            best[std::string(k)] = ValueEntry{std::string(v), tomb, seq};
        }
    };

    for (int lvl = kNumLevels - 1; lvl >= 0; --lvl) {
        for (const auto& tbl : levels_[lvl]) {
            for (const auto& rec : tbl->scan(start_key, end_key, bc)) {
                consider(rec.key, rec.seq, rec.value, rec.tombstone);
            }
        }
    }
    for (const auto& e : memtable_.entries()) {
        if (!start_key.empty() && e.key < start_key) continue;
        if (!end_key.empty() && e.key >= end_key) break;
        consider(e.key, e.seq, e.value, e.tombstone);
    }

    std::vector<std::pair<std::string, std::string>> out;
    out.reserve(best.size());
    for (auto& [k, v] : best) {
        if (!v.tombstone) {
            out.emplace_back(k, std::move(v.value));
        }
    }
    return out;
}

void LSMDB::flush() {
    std::unique_lock lock(mu_);
    flush_locked();
}

void LSMDB::flush_locked() {
    if (memtable_.empty()) {
        return;
    }
    auto snap = memtable_.entries();
    std::vector<SSTableRecord> recs;
    recs.reserve(snap.size());
    for (auto& e : snap) {
        recs.push_back(SSTableRecord{std::move(e.key), std::move(e.value), e.seq, e.tombstone});
    }

    const uint64_t id = next_sst_id_++;
    const auto path = sst_path(id);
    SSTable::write_from_entries(path, recs, opts_.bloom_bits_per_key);
    auto tbl = SSTable::open(path, id, 0);
    levels_[0].insert(levels_[0].begin(), std::move(tbl));
    logical_flushed_writes_ += recs.size();

    save_manifest_locked();
    memtable_.clear();
    wal_->reset();

    maybe_compact_locked();
}

void LSMDB::compact_all() {
    std::unique_lock lock(mu_);
    flush_locked();
    for (int lvl = 0; lvl < kNumLevels - 1; ++lvl) {
        if (!levels_[lvl].empty()) {
            compact_level_locked(lvl);
        }
    }
}

void LSMDB::maybe_compact_locked() {
    if (levels_[0].size() >= opts_.l0_compaction_trigger) {
        compact_level_locked(0);
    }
    if (levels_[1].size() >= 4) {
        compact_level_locked(1);
    }
}

void LSMDB::compact_level_locked(int src_level) {
    const int dst_level = src_level + 1;
    if (dst_level >= kNumLevels || levels_[src_level].empty()) {
        return;
    }

    std::vector<std::shared_ptr<SSTable>> src_tables = std::move(levels_[src_level]);
    levels_[src_level].clear();

    std::string min_k = src_tables.front()->min_key();
    std::string max_k = src_tables.front()->max_key();
    for (const auto& t : src_tables) {
        if (t->min_key() < min_k) min_k = t->min_key();
        if (t->max_key() > max_k) max_k = t->max_key();
    }

    std::vector<std::shared_ptr<SSTable>> overlapping_dst;
    std::vector<std::shared_ptr<SSTable>> kept_dst;
    for (auto& t : levels_[dst_level]) {
        if (t->max_key() < min_k || t->min_key() > max_k) {
            kept_dst.push_back(std::move(t));
        } else {
            overlapping_dst.push_back(std::move(t));
        }
    }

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

    const uint64_t oldest_snap = oldest_snapshot_seq_locked();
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
        const uint64_t id = next_sst_id_++;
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

    kept_dst.insert(kept_dst.end(), new_tables.begin(), new_tables.end());
    std::sort(kept_dst.begin(), kept_dst.end(),
              [](const auto& a, const auto& b) { return a->min_key() < b->min_key(); });
    levels_[dst_level] = std::move(kept_dst);
    ++compactions_run_;
    save_manifest_locked();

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
    s.memtable_entries = memtable_.size();
    s.memtable_bytes = memtable_.approx_bytes();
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
