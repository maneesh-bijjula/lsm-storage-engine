#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "lsm/block_cache.hpp"
#include "lsm/bloom.hpp"
#include "lsm/db.hpp"
#include "lsm/skiplist.hpp"
#include "lsm/sstable.hpp"
#include "lsm/wal.hpp"

namespace fs = std::filesystem;

namespace {

#define CHECK(cond)                                                                      \
    do {                                                                                 \
        if (!(cond)) {                                                                   \
            std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond "\n"; \
            std::exit(1);                                                                \
        }                                                                                \
    } while (0)

fs::path temp_dir(const std::string& name) {
    fs::path p = fs::temp_directory_path() / ("lsm_test_" + name);
    fs::remove_all(p);
    fs::create_directories(p);
    return p;
}

void test_skiplist_mvcc_ordering() {
    lsm::SkipList sl;
    sl.put("alpha", "v1", 1);
    sl.put("alpha", "v2", 3);
    sl.put("alpha", "", 5, true);
    sl.put("beta", "b1", 2);
    sl.put("beta", "b2", 4);

    CHECK(sl.size() == 5);
    CHECK(!sl.get("alpha", 0).has_value());
    CHECK(sl.get("alpha", 1)->value == "v1");
    CHECK(sl.get("alpha", 2)->value == "v1");
    CHECK(sl.get("alpha", 3)->value == "v2");
    CHECK(sl.get("alpha", 5)->tombstone == true);
    CHECK(sl.get("beta", 3)->value == "b1");
    CHECK(sl.get("beta", 4)->value == "b2");
    std::cout << "[PASS] skiplist_mvcc_ordering\n";
}

void test_bloom_filter_accuracy() {
    std::vector<std::string> keys;
    keys.reserve(5000);
    for (int i = 0; i < 5000; ++i) {
        keys.push_back("present-key-" + std::to_string(i));
    }
    const auto bf = lsm::BloomFilter::build(keys, 10);

    for (const auto& k : keys) {
        CHECK(bf.may_contain(k));
    }
    lsm::BloomFilter decoded;
    CHECK(lsm::BloomFilter::decode(bf.encode(), decoded));
    for (const auto& k : keys) {
        CHECK(decoded.may_contain(k));
    }

    int false_positives = 0;
    for (int i = 0; i < 10000; ++i) {
        if (decoded.may_contain("absent-key-" + std::to_string(i))) {
            ++false_positives;
        }
    }
    const double fpr = static_cast<double>(false_positives) / 10000.0;
    CHECK(fpr < 0.025);
    std::cout << "[PASS] bloom_filter_accuracy (FPR=" << (fpr * 100.0) << "%)\n";
}

void test_block_cache_lru_eviction() {
    lsm::BlockCache<std::string> cache(20);
    cache.put(1, 0, std::make_shared<std::string>("aaa"), 10);
    cache.put(1, 100, std::make_shared<std::string>("bbb"), 10);
    // Touch (1,0) so (1,100) becomes LRU victim.
    CHECK(*cache.get(1, 0) == "aaa");
    cache.put(2, 0, std::make_shared<std::string>("ccc"), 10);

    CHECK(cache.get(1, 100) == nullptr);
    CHECK(*cache.get(1, 0) == "aaa");
    CHECK(*cache.get(2, 0) == "ccc");
    const auto st = cache.stats();
    CHECK(st.hits == 3);
    CHECK(st.misses == 1);
    CHECK(st.evictions == 1);
    std::cout << "[PASS] block_cache_lru_eviction\n";
}

void test_wal_crash_recovery_with_torn_tail() {
    const auto dir = temp_dir("wal_recovery");
    {
        lsm::DBOptions opts;
        opts.memtable_flush_bytes = 1024 * 1024;
        auto db = lsm::LSMDB::open(dir, opts);
        for (int i = 0; i < 50; ++i) {
            db->put("k" + std::to_string(i), "val-" + std::to_string(i));
        }
        db->del("k10");
        db->put("k5", "updated-5");
    }

    {
        std::ofstream wal(dir / "wal.log", std::ios::binary | std::ios::app);
        const char torn[] = "\x20\x00\x00\x00\xDE\xAD\xBE\xEFpartial-torn";
        wal.write(torn, sizeof(torn) - 1);
    }

    auto recovered = lsm::LSMDB::open(dir);
    const auto st = recovered->stats();
    CHECK(st.wal_replayed_records == 52);
    CHECK(st.wal_corrupted_tail_bytes > 0);
    CHECK(recovered->get("k5") == "updated-5");
    CHECK(!recovered->get("k10").has_value());
    CHECK(recovered->get("k49") == "val-49");

    recovered->put("after", "ok");
    recovered.reset();
    auto reopened = lsm::LSMDB::open(dir);
    CHECK(reopened->get("after") == "ok");
    CHECK(reopened->stats().wal_corrupted_tail_bytes == 0);
    reopened.reset();

    fs::remove_all(dir);
    std::cout << "[PASS] wal_crash_recovery_with_torn_tail\n";
}

void test_write_batch_atomicity_and_torn_batch() {
    const auto dir = temp_dir("write_batch");
    {
        lsm::DBOptions opts;
        opts.memtable_flush_bytes = 1024 * 1024;
        auto db = lsm::LSMDB::open(dir, opts);

        lsm::WriteBatch b1;
        b1.put("acct:a", "90");
        b1.put("acct:b", "110");
        b1.del("temp:pending");
        db->write(b1);

        // Append a valid batch header and truncate its tail bytes to simulate mid-batch crash.
        lsm::WriteBatch b2;
        b2.put("acct:a", "0");
        b2.put("acct:b", "200");
        db->write(b2);
    }

    // Truncate last 5 bytes so the second batch CRC fails and must be rejected as a whole.
    const auto wal_path = dir / "wal.log";
    const auto sz = fs::file_size(wal_path);
    fs::resize_file(wal_path, sz - 5);

    auto recovered = lsm::LSMDB::open(dir);
    CHECK(recovered->get("acct:a") == "90");
    CHECK(recovered->get("acct:b") == "110");
    CHECK(!recovered->get("temp:pending").has_value());
    CHECK(recovered->stats().wal_corrupted_tail_bytes > 0);
    recovered.reset();

    fs::remove_all(dir);
    std::cout << "[PASS] write_batch_atomicity_and_torn_batch\n";
}

void test_mvcc_snapshots_survive_flush_and_compaction() {
    const auto dir = temp_dir("mvcc_snapshots");
    {
        lsm::DBOptions opts;
        opts.memtable_flush_bytes = 2048;
        opts.l0_compaction_trigger = 2;
        auto db = lsm::LSMDB::open(dir, opts);

        db->put("doc:1", "version-1");
        db->put("doc:2", "keep-me");
        auto snap1 = db->snapshot();

        db->put("doc:1", "version-2");
        db->del("doc:2");
        db->put("doc:3", "new-in-v2");
        auto snap2 = db->snapshot();

        // Force multiple flushes and full leveled compaction while snapshots are still active.
        for (int i = 0; i < 120; ++i) {
            db->put("pad:" + std::to_string(i), std::string(64, 'x'));
        }
        db->put("doc:1", "version-3");
        db->compact_all();

        CHECK(db->get("doc:1") == "version-3");
        CHECK(!db->get("doc:2").has_value());
        CHECK(db->get("doc:3") == "new-in-v2");

        CHECK(db->get("doc:1", &snap1) == "version-1");
        CHECK(db->get("doc:2", &snap1) == "keep-me");
        CHECK(!db->get("doc:3", &snap1).has_value());

        CHECK(db->get("doc:1", &snap2) == "version-2");
        CHECK(!db->get("doc:2", &snap2).has_value());
        CHECK(db->get("doc:3", &snap2) == "new-in-v2");

        const auto s1 = db->scan("doc:", "doc:~", &snap1);
        CHECK(s1.size() == 2);
        CHECK(s1[0].first == "doc:1" && s1[0].second == "version-1");
        CHECK(s1[1].first == "doc:2" && s1[1].second == "keep-me");
    }

    fs::remove_all(dir);
    std::cout << "[PASS] mvcc_snapshots_survive_flush_and_compaction\n";
}

void test_flush_overwrite_compaction_and_scan() {
    const auto dir = temp_dir("compaction");
    lsm::DBOptions opts;
    opts.memtable_flush_bytes = 2048;
    opts.l0_compaction_trigger = 3;
    opts.max_sst_bytes = 8192;

    uint64_t bytes_before = 0;
    {
        auto db = lsm::LSMDB::open(dir, opts);
        for (int round = 0; round < 3; ++round) {
            for (int i = 0; i < 300; ++i) {
                char key[32];
                std::snprintf(key, sizeof(key), "user:%04d", i);
                db->put(key, "round-" + std::to_string(round) + "-" + std::string(40, static_cast<char>('a' + round)));
            }
        }
        for (int i = 0; i < 100; ++i) {
            char key[32];
            std::snprintf(key, sizeof(key), "user:%04d", i);
            db->del(key);
        }
        db->flush();
        bytes_before = db->stats().total_sst_bytes;
        db->compact_all();
        const auto st = db->stats();
        CHECK(st.level_files[0] == 0);
        CHECK(st.compactions_run >= 1);
        CHECK(st.total_sst_bytes < bytes_before);

        for (int i = 0; i < 100; ++i) {
            char key[32];
            std::snprintf(key, sizeof(key), "user:%04d", i);
            CHECK(!db->get(key).has_value());
        }
        for (int i = 100; i < 300; ++i) {
            char key[32];
            std::snprintf(key, sizeof(key), "user:%04d", i);
            CHECK(db->get(key).value() == "round-2-" + std::string(40, 'c'));
        }

        const auto scanned = db->scan("user:0095", "user:0105");
        CHECK(scanned.size() == 5);
        CHECK(scanned.front().first == "user:0100");
        CHECK(scanned.back().first == "user:0104");
    }

    auto reopened = lsm::LSMDB::open(dir, opts);
    CHECK(!reopened->get("user:0050").has_value());
    CHECK(reopened->get("user:0250").value() == "round-2-" + std::string(40, 'c'));
    reopened.reset();

    fs::remove_all(dir);
    std::cout << "[PASS] flush_overwrite_compaction_and_scan\n";
}

void test_corrupted_sstable_rejected() {
    const auto dir = temp_dir("corrupt_sst");
    const auto sst_file = dir / "bad.sst";
    std::vector<lsm::SSTableRecord> recs;
    recs.push_back(lsm::SSTableRecord{"prefix:key:0001", "hello", 1, false});
    recs.push_back(lsm::SSTableRecord{"prefix:key:0002", "world", 2, false});
    lsm::SSTable::write_from_entries(sst_file, recs);

    // Flip a byte inside the data block to trigger CRC rejection.
    {
        std::fstream f(sst_file, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(10);
        char b = 0x5A;
        f.write(&b, 1);
    }

    auto tbl = lsm::SSTable::open(sst_file, 1, 0);
    bool threw = false;
    try {
        lsm::ValueEntry out;
        (void)tbl->get("prefix:key:0001", 10, out, false, nullptr, nullptr);
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);

    // Corrupt trailing magic bytes -> SSTable::open must reject cleanly.
    {
        std::fstream f(sst_file, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(-1, std::ios::end);
        char b = 0x00;
        f.write(&b, 1);
    }
    bool open_threw = false;
    try {
        (void)lsm::SSTable::open(sst_file, 2, 0);
    } catch (const std::runtime_error&) {
        open_threw = true;
    }
    CHECK(open_threw);

    fs::remove_all(dir);
    std::cout << "[PASS] corrupted_sstable_rejected\n";
}

void test_concurrent_readers_writers_and_snapshots() {
    const auto dir = temp_dir("concurrency");
    {
        lsm::DBOptions opts;
        opts.memtable_flush_bytes = 4096;
        auto db = lsm::LSMDB::open(dir, opts);

        db->put("seed", "initial");
        auto snap = db->snapshot();

        std::vector<std::thread> writers;
        for (int t = 0; t < 4; ++t) {
            writers.emplace_back([&, t] {
                for (int i = 0; i < 200; ++i) {
                    db->put("t" + std::to_string(t) + ":k" + std::to_string(i), "v" + std::to_string(i));
                }
            });
        }
        std::vector<std::thread> readers;
        for (int t = 0; t < 4; ++t) {
            readers.emplace_back([&, t] {
                for (int i = 0; i < 300; ++i) {
                    (void)db->get("t" + std::to_string(t % 4) + ":k" + std::to_string(i % 200));
                    CHECK(db->get("seed", &snap) == "initial");
                }
            });
        }
        for (auto& th : writers) th.join();
        for (auto& th : readers) th.join();

        for (int t = 0; t < 4; ++t) {
            for (int i = 0; i < 200; ++i) {
                CHECK(db->get("t" + std::to_string(t) + ":k" + std::to_string(i)) == "v" + std::to_string(i));
            }
        }
    }

    fs::remove_all(dir);
    std::cout << "[PASS] concurrent_readers_writers_and_snapshots\n";
}

void test_streaming_iterator_and_async_bg_flush() {
    const auto dir = temp_dir("async_iterator");
    {
        lsm::DBOptions opts;
        opts.memtable_flush_bytes = 2048;
        opts.l0_compaction_trigger = 3;
        opts.async_flush = true;
        auto db = lsm::LSMDB::open(dir, opts);

        for (int i = 0; i < 400; ++i) {
            char key[32];
            std::snprintf(key, sizeof(key), "iter:%04d", i);
            db->put(key, "v-" + std::to_string(i));
        }
        auto snap = db->snapshot();
        db->del("iter:0010");
        db->put("iter:0011", "newer");
        db->flush();

        auto it_snap = db->new_iterator("iter:0009", "iter:0013", &snap);
        std::vector<std::pair<std::string, std::string>> got_snap;
        while (it_snap.valid()) {
            got_snap.emplace_back(std::string(it_snap.key()), std::string(it_snap.value()));
            it_snap.next();
        }
        CHECK(got_snap.size() == 4);
        CHECK(got_snap[1].first == "iter:0010" && got_snap[1].second == "v-10");
        CHECK(got_snap[2].first == "iter:0011" && got_snap[2].second == "v-11");

        auto it_lim = db->new_iterator("iter:0000");
        int count = 0;
        while (it_lim.valid() && count < 5) {
            ++count;
            it_lim.next();
        }
        CHECK(count == 5);
        CHECK(db->stats().bg_flushes >= 1);
    }

    fs::remove_all(dir);
    std::cout << "[PASS] streaming_iterator_and_async_bg_flush\n";
}

}  // namespace

int main() {
    test_skiplist_mvcc_ordering();
    test_bloom_filter_accuracy();
    test_block_cache_lru_eviction();
    test_wal_crash_recovery_with_torn_tail();
    test_write_batch_atomicity_and_torn_batch();
    test_mvcc_snapshots_survive_flush_and_compaction();
    test_flush_overwrite_compaction_and_scan();
    test_corrupted_sstable_rejected();
    test_concurrent_readers_writers_and_snapshots();
    test_streaming_iterator_and_async_bg_flush();
    std::cout << "All 10 LSM storage engine v3 tests passed.\n";
    return 0;
}
