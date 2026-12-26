#include "lsm/db.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <fstream>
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
    bool tombstone = false;
    uint64_t precedence = 0;  // Higher = newer version.
    size_t table_idx = 0;
    size_t entry_idx = 0;
};

struct MergeCmp {
    bool operator()(const MergeItem& a, const MergeItem& b) const {
        if (a.key != b.key) return a.key > b.key;  // Min-heap by key.
        return a.precedence < b.precedence;        // Newest precedence popped first.
    }
};

}  // namespace

std::unique_ptr<LSMDB> LSMDB::open(const std::filesystem::path& dir, DBOptions options) {
    auto db = std::unique_ptr<LSMDB>(new LSMDB(dir, options));
    db->recover();
    return db;
}

LSMDB::LSMDB(std::filesystem::path dir, DBOptions options)
    : dir_(std::move(dir)), opts_(options) {
    std::filesystem::create_directories(dir_ / "sst");
}

std::filesystem::path LSMDB::sst_path(uint64_t id) const {
    return dir_ / "sst" / (std::to_string(id) + ".sst");
}

void LSMDB::recover() {
    load_manifest();
    const auto wal_path = dir_ / "wal.log";
    const auto replay = WriteAheadLog::replay(wal_path, [this](WalOp op, std::string_view k, std::string_view v) {
        if (op == WalOp::kPut) {
            memtable_.put(k, v, false);
        } else {
            memtable_.put(k, "", true);
        }
    });
    wal_replayed_records_ = replay.records_replayed;
    wal_corrupted_tail_bytes_ = replay.corrupted_tail_bytes;
    wal_ = std::make_unique<WriteAheadLog>(wal_path, opts_.sync_wal);
    if (wal_corrupted_tail_bytes_ > 0) {
        // Rewrite clean WAL after discarding a torn tail record from a simulated crash.
        wal_->reset();
        for (const auto& e : memtable_.entries()) {
            wal_->append(e.tombstone ? WalOp::kDelete : WalOp::kPut, e.key, e.value);
        }
        wal_->sync();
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
    // L0 newest-first; L1+ sorted by min_key ascending.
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
    for (int lvl = 0; lvl < kNumLevels; ++lvl) {
        for (const auto& t : levels_[lvl]) {
            out << "SST " << lvl << " " << t->id() << "\n";
        }
    }
    out.flush();
    out.close();

    const int fd = ::open(tmp.c_str(), O_RDONLY);
    if (fd >= 0) {
        ::fsync(fd);
        ::close(fd);
    }
    std::filesystem::rename(tmp, mpath);
}

void LSMDB::put(std::string_view key, std::string_view value) {
    std::unique_lock lock(mu_);
    wal_->append(WalOp::kPut, key, value);
    memtable_.put(key, value, false);
    if (memtable_.approx_bytes() >= opts_.memtable_flush_bytes) {
        flush_locked();
    }
}

void LSMDB::del(std::string_view key) {
    std::unique_lock lock(mu_);
    wal_->append(WalOp::kDelete, key, "");
    memtable_.put(key, "", true);
    if (memtable_.approx_bytes() >= opts_.memtable_flush_bytes) {
        flush_locked();
    }
}

std::optional<std::string> LSMDB::get(std::string_view key) const {
    std::shared_lock lock(mu_);
    if (auto mem = memtable_.get(key); mem.has_value()) {
        if (mem->tombstone) return std::nullopt;
        return mem->value;
    }

    ReadMetrics local;
    ValueEntry found;
    // L0 tables may overlap; check newest ID first.
    for (const auto& tbl : levels_[0]) {
        if (tbl->get(key, found, opts_.use_bloom_filters, &local)) {
            std::lock_guard ml(metrics_mu_);
            read_metrics_.bloom_checked += local.bloom_checked;
            read_metrics_.bloom_skipped += local.bloom_skipped;
            read_metrics_.blocks_read += local.blocks_read;
            if (found.tombstone) return std::nullopt;
            return found.value;
        }
    }

    // L1+ tables have disjoint sorted key ranges; binary search the candidate table.
    for (int lvl = 1; lvl < kNumLevels; ++lvl) {
        const auto& vec = levels_[lvl];
        auto it = std::lower_bound(vec.begin(), vec.end(), key,
                                   [](const auto& tbl, std::string_view k) { return tbl->max_key() < k; });
        if (it != vec.end() && (*it)->min_key() <= key) {
            if ((*it)->get(key, found, opts_.use_bloom_filters, &local)) {
                std::lock_guard ml(metrics_mu_);
                read_metrics_.bloom_checked += local.bloom_checked;
                read_metrics_.bloom_skipped += local.bloom_skipped;
                read_metrics_.blocks_read += local.blocks_read;
                if (found.tombstone) return std::nullopt;
                return found.value;
            }
        }
    }

    std::lock_guard ml(metrics_mu_);
    read_metrics_.bloom_checked += local.bloom_checked;
    read_metrics_.bloom_skipped += local.bloom_skipped;
    read_metrics_.blocks_read += local.blocks_read;
    return std::nullopt;
}

std::vector<std::pair<std::string, std::string>> LSMDB::scan(std::string_view start_key, std::string_view end_key) const {
    std::shared_lock lock(mu_);
    // Merge from oldest level to newest so newer entries cleanly overwrite older versions.
    std::map<std::string, ValueEntry> merged;
    for (int lvl = kNumLevels - 1; lvl >= 1; --lvl) {
        for (const auto& tbl : levels_[lvl]) {
            for (auto& rec : tbl->scan(start_key, end_key)) {
                merged[rec.key] = ValueEntry{std::move(rec.value), rec.tombstone};
            }
        }
    }
    // L0 newest-first -> iterate reverse (oldest-first).
    for (auto it = levels_[0].rbegin(); it != levels_[0].rend(); ++it) {
        for (auto& rec : (*it)->scan(start_key, end_key)) {
            merged[rec.key] = ValueEntry{std::move(rec.value), rec.tombstone};
        }
    }
    for (const auto& e : memtable_.entries()) {
        if (!start_key.empty() && e.key < start_key) continue;
        if (!end_key.empty() && e.key >= end_key) break;
        merged[e.key] = ValueEntry{e.value, e.tombstone};
    }

    std::vector<std::pair<std::string, std::string>> out;
    out.reserve(merged.size());
    for (auto& [k, v] : merged) {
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
        recs.push_back(SSTableRecord{std::move(e.key), std::move(e.value), e.tombstone});
    }

    const uint64_t id = next_sst_id_++;
    const auto path = sst_path(id);
    SSTable::write_from_entries(path, recs, opts_.bloom_bits_per_key);
    auto tbl = SSTable::open(path, id, 0);
    levels_[0].insert(levels_[0].begin(), std::move(tbl));  // Keep L0 newest-first.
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

    // Compute overlapping key range from src_tables.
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

    // Load sorted runs and perform K-way merge keeping only the newest version per key.
    struct Run {
        std::vector<SSTableRecord> recs;
        uint64_t precedence;
    };
    std::vector<Run> runs;
    runs.reserve(src_tables.size() + overlapping_dst.size());
    for (const auto& t : overlapping_dst) {
        runs.push_back(Run{t->read_all(), t->id()});
    }
    for (const auto& t : src_tables) {
        runs.push_back(Run{t->read_all(), t->id() + (1ULL << 48)});  // src_level is always newer than dst_level.
    }

    std::priority_queue<MergeItem, std::vector<MergeItem>, MergeCmp> pq;
    for (size_t i = 0; i < runs.size(); ++i) {
        if (!runs[i].recs.empty()) {
            const auto& first = runs[i].recs[0];
            pq.push(MergeItem{first.key, first.value, first.tombstone, runs[i].precedence, i, 0});
        }
    }

    // Drop tombstones only at the bottommost level when no lower level can hold shadowed values.
    const bool drop_tombstones = (dst_level == kNumLevels - 1);
    std::vector<SSTableRecord> merged;
    std::string last_key;
    bool has_last = false;

    while (!pq.empty()) {
        MergeItem cur = pq.top();
        pq.pop();

        if (cur.entry_idx + 1 < runs[cur.table_idx].recs.size()) {
            const auto& nxt = runs[cur.table_idx].recs[cur.entry_idx + 1];
            pq.push(MergeItem{nxt.key, nxt.value, nxt.tombstone, runs[cur.table_idx].precedence, cur.table_idx, cur.entry_idx + 1});
        }

        if (has_last && cur.key == last_key) {
            continue;  // Shadowed older version.
        }
        has_last = true;
        last_key = cur.key;
        if (drop_tombstones && cur.tombstone) {
            continue;
        }
        merged.push_back(SSTableRecord{std::move(cur.key), std::move(cur.value), cur.tombstone});
    }

    // Split merged output into non-overlapping SSTables targeting opts_.max_sst_bytes.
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
        chunk_bytes += rec.key.size() + rec.value.size() + 9;
        chunk.push_back(std::move(rec));
        if (chunk_bytes >= opts_.max_sst_bytes) {
            emit_chunk();
        }
    }
    emit_chunk();

    // Install new tables, update MANIFEST atomically, then unlink obsolete SSTable files.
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
    return s;
}

void LSMDB::set_use_bloom_filters(bool enabled) {
    std::unique_lock lock(mu_);
    opts_.use_bloom_filters = enabled;
}

}  // namespace lsm
