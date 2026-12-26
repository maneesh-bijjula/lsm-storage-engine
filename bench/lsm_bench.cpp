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
    const fs::path dir = fs::temp_directory_path() / "lsm_bench_run";
    fs::remove_all(dir);

    constexpr int kNumWrites = 50000;
    constexpr int kMissingReads = 20000;
    constexpr int kHitReads = 20000;
    const std::string value(128, 'v');

    lsm::DBOptions opts;
    opts.memtable_flush_bytes = 512 * 1024;
    opts.l0_compaction_trigger = 4;
    opts.max_sst_bytes = 2 * 1024 * 1024;
    opts.bloom_bits_per_key = 10;
    opts.sync_wal = false;
    opts.use_bloom_filters = true;

    auto db = lsm::LSMDB::open(dir, opts);

    // 1. Sequential write throughput (50,000 keys, 128B value).
    std::vector<std::string> keys;
    keys.reserve(kNumWrites);
    for (int i = 0; i < kNumWrites; ++i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key:%08d", i);
        keys.emplace_back(buf);
    }

    auto t0 = Clock::now();
    for (const auto& k : keys) {
        db->put(k, value);
    }
    db->flush();
    const double seq_ms = ms_since(t0);
    const double seq_ops = (kNumWrites / (seq_ms / 1000.0));
    const double seq_mb = ((kNumWrites * (12.0 + 128.0)) / (1024.0 * 1024.0)) / (seq_ms / 1000.0);
    std::cout << std::fixed << std::setprecision(2)
              << "sequential_writes: " << seq_ops << " ops/s (" << seq_mb << " MB/s, " << seq_ms << " ms)\n";

    // 2. Random overwrites + tombstones to measure compaction reclamation.
    std::mt19937 rng(42);
    std::uniform_int_distribution<int> dist(0, kNumWrites - 1);
    auto t1 = Clock::now();
    for (int i = 0; i < 30000; ++i) {
        db->put(keys[dist(rng)], value);
    }
    for (int i = 0; i < 10000; ++i) {
        db->del(keys[i]);
    }
    db->flush();
    const double rand_ms = ms_since(t1);
    const uint64_t bytes_before = db->stats().total_sst_bytes;
    auto tc = Clock::now();
    db->compact_all();
    const double compact_ms = ms_since(tc);
    const uint64_t bytes_after = db->stats().total_sst_bytes;
    std::cout << "random_overwrites_and_deletes: " << (40000.0 / (rand_ms / 1000.0)) << " ops/s (" << rand_ms << " ms)\n";
    std::cout << "compaction: " << (bytes_before / 1024.0 / 1024.0) << " MB -> "
              << (bytes_after / 1024.0 / 1024.0) << " MB ("
              << (100.0 * (1.0 - static_cast<double>(bytes_after) / bytes_before))
              << "% reclaimed in " << compact_ms << " ms)\n";

    // 3. Random missing-key lookups: Bloom Filter ON vs OFF.
    std::vector<std::string> missing;
    missing.reserve(kMissingReads);
    for (int i = 0; i < kMissingReads; ++i) {
        char buf[32];
        // Interleave strictly inside existing key range so min/max checks can't short-circuit.
        std::snprintf(buf, sizeof(buf), "key:%08d-x", dist(rng));
        missing.emplace_back(buf);
    }

    auto measure_missing = [&](bool use_bloom, const char* label) {
        db->set_use_bloom_filters(use_bloom);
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
        const double ops = kMissingReads / (total_ms / 1000.0);
        std::cout << label << ": " << ops << " ops/s"
                  << " p50=" << us_of(lats[kMissingReads * 50 / 100]) << "us"
                  << " p99=" << us_of(lats[kMissingReads * 99 / 100]) << "us"
                  << " blocks_read=" << (after.blocks_read - before.blocks_read)
                  << " bloom_skipped=" << (after.bloom_skipped - before.bloom_skipped) << "\n";
    };

    measure_missing(false, "missing_reads_bloom_off");
    measure_missing(true, "missing_reads_bloom_on ");

    // 4. Existing-key point reads (Bloom ON).
    db->set_use_bloom_filters(true);
    std::uniform_int_distribution<int> live_dist(10000, kNumWrites - 1);
    std::vector<Clock::duration> hit_lats;
    hit_lats.reserve(kHitReads);
    auto th = Clock::now();
    for (int i = 0; i < kHitReads; ++i) {
        auto r0 = Clock::now();
        auto val = db->get(keys[live_dist(rng)]);
        if (!val.has_value()) {
            std::cerr << "ERROR: missing live key!\n";
            return 1;
        }
        hit_lats.push_back(Clock::now() - r0);
    }
    const double hit_ms = ms_since(th);
    std::sort(hit_lats.begin(), hit_lats.end());
    std::cout << "point_reads_live_keys: " << (kHitReads / (hit_ms / 1000.0)) << " ops/s"
              << " p50=" << us_of(hit_lats[kHitReads * 50 / 100]) << "us"
              << " p99=" << us_of(hit_lats[kHitReads * 99 / 100]) << "us\n";

    // 5. Range scan throughput (1000 consecutive keys x 50 runs).
    auto tr = Clock::now();
    size_t scanned_total = 0;
    for (int i = 0; i < 50; ++i) {
        auto rows = db->scan("key:00020000", "key:00021000");
        scanned_total += rows.size();
    }
    const double scan_ms = ms_since(tr);
    std::cout << "range_scan: " << (scanned_total / (scan_ms / 1000.0)) << " keys/s (" << scanned_total << " keys in " << scan_ms << " ms)\n";

    fs::remove_all(dir);
    return 0;
}
