#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <vector>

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

void test_skiplist_ordering_and_tombstones() {
    lsm::SkipList sl;
    sl.put("delta", "4");
    sl.put("alpha", "1");
    sl.put("charlie", "3");
    sl.put("bravo", "2");
    sl.put("bravo", "22");
    sl.put("charlie", "", true);

    CHECK(sl.size() == 4);
    CHECK(sl.get("alpha")->value == "1");
    CHECK(sl.get("bravo")->value == "22");
    CHECK(sl.get("charlie")->tombstone == true);
    CHECK(!sl.get("missing").has_value());

    const auto snap = sl.entries();
    CHECK(snap.size() == 4);
    CHECK(snap[0].key == "alpha" && snap[1].key == "bravo" && snap[2].key == "charlie" && snap[3].key == "delta");
    std::cout << "[PASS] skiplist_ordering_and_tombstones\n";
}

void test_bloom_filter_accuracy() {
    std::vector<std::string> keys;
    keys.reserve(5000);
    for (int i = 0; i < 5000; ++i) {
        keys.push_back("present-key-" + std::to_string(i));
    }
    const auto bf = lsm::BloomFilter::build(keys, 10);

    // Zero false negatives allowed.
    for (const auto& k : keys) {
        CHECK(bf.may_contain(k));
    }

    // Encode/decode round-trip.
    lsm::BloomFilter decoded;
    CHECK(lsm::BloomFilter::decode(bf.encode(), decoded));
    for (const auto& k : keys) {
        CHECK(decoded.may_contain(k));
    }

    // Measure empirical FP rate on 10,000 unseen keys (expected ~0.8%, assert < 2.5%).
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

void test_wal_crash_recovery_with_torn_tail() {
    const auto dir = temp_dir("wal_recovery");
    {
        lsm::DBOptions opts;
        opts.memtable_flush_bytes = 1024 * 1024;  // Keep everything in MemTable + WAL.
        auto db = lsm::LSMDB::open(dir, opts);
        for (int i = 0; i < 50; ++i) {
            db->put("k" + std::to_string(i), "val-" + std::to_string(i));
        }
        db->del("k10");
        db->put("k5", "updated-5");
    }

    // Simulate power loss mid-write by appending partial garbage bytes to wal.log.
    {
        std::ofstream wal(dir / "wal.log", std::ios::binary | std::ios::app);
        const char torn[] = "\x20\x00\x00\x00\xDE\xAD\xBE\xEFpartial-torn";
        wal.write(torn, sizeof(torn) - 1);
    }

    // Reopen and verify all 50 intact records recovered and torn tail discarded.
    auto recovered = lsm::LSMDB::open(dir);
    const auto st = recovered->stats();
    CHECK(st.wal_replayed_records == 52);
    CHECK(st.wal_corrupted_tail_bytes > 0);
    CHECK(recovered->get("k5") == "updated-5");
    CHECK(!recovered->get("k10").has_value());
    CHECK(recovered->get("k49") == "val-49");

    // Verify new writes persist cleanly after WAL repair.
    recovered->put("after", "ok");
    recovered.reset();
    auto reopened = lsm::LSMDB::open(dir);
    CHECK(reopened->get("after") == "ok");
    CHECK(reopened->stats().wal_corrupted_tail_bytes == 0);

    fs::remove_all(dir);
    std::cout << "[PASS] wal_crash_recovery_with_torn_tail\n";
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
        // Write 300 keys, then overwrite half of them multiple times and delete 100.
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

        // Verify exact state after full leveled compaction.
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

        // Verify range scan respects bounds and tombstones.
        const auto scanned = db->scan("user:0095", "user:0105");
        CHECK(scanned.size() == 5);
        CHECK(scanned.front().first == "user:0100");
        CHECK(scanned.back().first == "user:0104");
    }

    // Reopen from MANIFEST and re-verify durability.
    auto reopened = lsm::LSMDB::open(dir, opts);
    CHECK(!reopened->get("user:0050").has_value());
    CHECK(reopened->get("user:0250").value() == "round-2-" + std::string(40, 'c'));

    fs::remove_all(dir);
    std::cout << "[PASS] flush_overwrite_compaction_and_scan\n";
}

void test_concurrent_readers_and_writers() {
    const auto dir = temp_dir("concurrency");
    lsm::DBOptions opts;
    opts.memtable_flush_bytes = 4096;
    auto db = lsm::LSMDB::open(dir, opts);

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

    fs::remove_all(dir);
    std::cout << "[PASS] concurrent_readers_and_writers\n";
}

}  // namespace

int main() {
    test_skiplist_ordering_and_tombstones();
    test_bloom_filter_accuracy();
    test_wal_crash_recovery_with_torn_tail();
    test_flush_overwrite_compaction_and_scan();
    test_concurrent_readers_and_writers();
    std::cout << "All 5 LSM storage engine tests passed.\n";
    return 0;
}
