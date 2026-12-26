#include <algorithm>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <random>
#include <string>
#include <vector>

#include "lsm/db.hpp"

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

namespace {

double ms_since(Clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

double us_of(Clock::duration d) {
    return std::chrono::duration<double, std::micro>(d).count();
}

}  // namespace

int main() {
    const fs::path dir = fs::temp_directory_path() / "lsm_bench_v2";
    fs::remove_all(dir);

    constexpr int kNumWrites = 50000;
    constexpr int kMissingReads = 20000;
    constexpr int kHotReads = 40000;
    const std::string value(128, 'v');

    lsm::DBOptions opts;
    opts.memtable_flush_bytes = 512 * 1024;
    opts.l0_compaction_trigger = 4;
    opts.max_sst_bytes = 2 * 1024 * 1024;
    opts.block_cache_bytes = 8 * 1024 * 1024;
    opts.bloom_bits_per_key = 10;
    opts.sync_wal = false;
    opts.use_bloom_filters = true;
    opts.use_block_cache = true;

    auto db = lsm::LSMDB::open(dir, opts);

    // Long shared prefix showcases LSMTABL2 prefix compression.
    std::vector<std::string> keys;
    keys.reserve(kNumWrites);
    for (int i = 0; i < kNumWrites; ++i) {
        char buf[64];
        std::snprintf(buf, sizeof(buf), "tenant:acme:service:orders:key:%08d", i);
        keys.emplace_back(buf);
    }

    // 1. Sequential write throughput.
    auto t0 = Clock::now();
    for (const auto& k : keys) {
        db->put(k, value);
    }
    db->flush();
    const double seq_ms = ms_since(t0);
    const double raw_mb = (kNumWrites * (keys[0].size() + value.size())) / (1024.0 * 1024.0);
    std::cout << std::fixed << std::setprecision(2)
              << "sequential_writes: " << (kNumWrites / (seq_ms / 1000.0)) << " ops/s ("
              << (raw_mb / (seq_ms / 1000.0)) << " MB/s, " << seq_ms << " ms)\n";

    // 2. WriteBatch throughput (100 ops per atomic batch).
    auto tb = Clock::now();
    for (int i = 0; i < 20000; i += 100) {
        lsm::WriteBatch batch;
        for (int j = 0; j < 100; ++j) {
            batch.put(keys[i + j], value);
        }
        db->write(batch);
    }
    db->flush();
    const double batch_ms = ms_since(tb);
    std::cout << "write_batch_100: " << (20000.0 / (batch_ms / 1000.0)) << " ops/s (" << batch_ms << " ms)\n";

    // 3. Random deletes + compaction + prefix-compressed SSTable size vs logical bytes.
    for (int i = 0; i < 10000; ++i) {
        db->del(keys[i]);
    }
    db->flush();
    const uint64_t bytes_before = db->stats().total_sst_bytes;
    auto tc = Clock::now();
    db->compact_all();
    const double compact_ms = ms_since(tc);
    const uint64_t bytes_after = db->stats().total_sst_bytes;
    const double live_logical_mb = (40000.0 * (keys[0].size() + value.size())) / (1024.0 * 1024.0);
    std::cout << "compaction: " << (bytes_before / 1024.0 / 1024.0) << " MB -> "
              << (bytes_after / 1024.0 / 1024.0) << " MB ("
              << (100.0 * (1.0 - static_cast<double>(bytes_after) / bytes_before))
              << "% reclaimed in " << compact_ms << " ms; live_logical=" << live_logical_mb << " MB)\n";

    // 4. Missing-key lookups: Bloom Filter ON vs OFF.
    std::mt19937 rng(42);
    std::uniform_int_distribution<int> dist(0, kNumWrites - 1);
    std::vector<std::string> missing;
    missing.reserve(kMissingReads);
    for (int i = 0; i < kMissingReads; ++i) {
        char buf[64];
        std::snprintf(buf, sizeof(buf), "tenant:acme:service:orders:key:%08d-x", dist(rng));
        missing.emplace_back(buf);
    }

    auto measure_missing = [&](bool use_bloom, const char* label) {
        db->set_use_bloom_filters(use_bloom);
        db->set_use_block_cache(false);
        const auto before = db->stats().reads;
        std::vector<Clock::duration> lats;
        lats.reserve(kMissingReads);
        auto ts = Clock::now();
        for (const auto& k : missing) {
            auto r0 = Clock::now();
            volatile bool hit = db->get(k).has_value();
            (void)hit;
            lats.push_back(Clock::now() - r0);
        }
        const double total_ms = ms_since(ts);
        const auto after = db->stats().reads;
        std::sort(lats.begin(), lats.end());
        std::cout << label << ": " << (kMissingReads / (total_ms / 1000.0)) << " ops/s"
                  << " p50=" << us_of(lats[kMissingReads * 50 / 100]) << "us"
                  << " p99=" << us_of(lats[kMissingReads * 99 / 100]) << "us"
                  << " blocks_read=" << (after.blocks_read - before.blocks_read)
                  << " bloom_skipped=" << (after.bloom_skipped - before.bloom_skipped) << "\n";
    };
    measure_missing(false, "missing_reads_bloom_off");
    measure_missing(true, "missing_reads_bloom_on ");

    // 5. Hot-key point reads: LRU Block Cache OFF vs ON (working set = 1,000 keys).
    std::uniform_int_distribution<int> hot_dist(15000, 16000);
    auto measure_hot = [&](bool use_cache, const char* label) {
        db->set_use_bloom_filters(true);
        db->set_use_block_cache(use_cache);
        const auto before_bc = db->stats().block_cache;
        std::vector<Clock::duration> lats;
        lats.reserve(kHotReads);
        auto ts = Clock::now();
        for (int i = 0; i < kHotReads; ++i) {
            auto r0 = Clock::now();
            auto val = db->get(keys[hot_dist(rng)]);
            if (!val.has_value()) {
                std::cerr << "ERROR: missing live hot key\n";
                std::exit(1);
            }
            lats.push_back(Clock::now() - r0);
        }
        const double total_ms = ms_since(ts);
        const auto after_bc = db->stats().block_cache;
        std::sort(lats.begin(), lats.end());
        std::cout << label << ": " << (kHotReads / (total_ms / 1000.0)) << " ops/s"
                  << " p50=" << us_of(lats[kHotReads * 50 / 100]) << "us"
                  << " p99=" << us_of(lats[kHotReads * 99 / 100]) << "us"
                  << " cache_hits=" << (after_bc.hits - before_bc.hits) << "\n";
    };
    measure_hot(false, "hot_reads_cache_off");
    measure_hot(true, "hot_reads_cache_on ");

    // 6. Range scan throughput (1,000 keys x 50 runs, Block Cache warm).
    auto tr = Clock::now();
    size_t scanned_total = 0;
    for (int i = 0; i < 50; ++i) {
        auto rows = db->scan("tenant:acme:service:orders:key:00020000", "tenant:acme:service:orders:key:00021000");
        scanned_total += rows.size();
    }
    const double scan_ms = ms_since(tr);
    std::cout << "range_scan: " << (scanned_total / (scan_ms / 1000.0)) << " keys/s (" << scanned_total << " keys in " << scan_ms << " ms)\n";

    // 7. Early-stop streaming Iterator (LIMIT 100 across 40K live keys).
    auto ti = Clock::now();
    size_t iter_total = 0;
    for (int i = 0; i < 100; ++i) {
        auto it = db->new_iterator("tenant:acme:service:orders:key:00020000");
        int n = 0;
        while (it.valid() && n < 100) {
            ++n;
            it.next();
        }
        iter_total += n;
    }
    const double iter_ms = ms_since(ti);
    std::cout << "streaming_iterator_limit100: " << (iter_ms * 1000.0 / 100.0) << " us/query (" << iter_total << " keys)\n";

    // 8. Foreground write tail latency: inline sync flush vs async immutable MemTable flush.
    auto measure_write_tail = [&](bool async_flush, const char* label) {
        const fs::path wdir = fs::temp_directory_path() / (async_flush ? "lsm_bench_async" : "lsm_bench_sync");
        fs::remove_all(wdir);
        lsm::DBOptions wopts;
        wopts.memtable_flush_bytes = 256 * 1024;
        wopts.l0_compaction_trigger = 4;
        wopts.async_flush = async_flush;
        auto wdb = lsm::LSMDB::open(wdir, wopts);

        constexpr int kTailWrites = 20000;
        std::vector<Clock::duration> lats;
        lats.reserve(kTailWrites);
        for (int i = 0; i < kTailWrites; ++i) {
            auto w0 = Clock::now();
            wdb->put(keys[i], value);
            lats.push_back(Clock::now() - w0);
        }
        std::sort(lats.begin(), lats.end());
        std::cout << label << ": p50=" << us_of(lats[kTailWrites * 50 / 100])
                  << "us p99=" << us_of(lats[kTailWrites * 99 / 100])
                  << "us max=" << us_of(lats.back()) << "us\n";
        wdb.reset();
        fs::remove_all(wdir);
    };
    measure_write_tail(false, "write_tail_sync_flush ");
    measure_write_tail(true,  "write_tail_async_flush");

    db.reset();
    fs::remove_all(dir);
    return 0;
}
