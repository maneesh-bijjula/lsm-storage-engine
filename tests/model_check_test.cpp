#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <map>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include "lsm/coding.hpp"
#include "lsm/db.hpp"
#include "lsm/wal.hpp"
#include "lsm/write_batch.hpp"

#define CHECK(cond)                                                                           \
    do {                                                                                      \
        if (!(cond)) {                                                                        \
            throw std::runtime_error(std::string("CHECK failed at line ") +                   \
                                     std::to_string(__LINE__) + ": " + #cond);                \
        }                                                                                     \
    } while (0)

namespace {

using Oracle = std::map<std::string, std::string>;

struct HeldSnapshot {
    lsm::Snapshot snap;
    Oracle state;
};

std::string make_key(std::mt19937_64& rng, size_t key_space) {
    const uint64_t idx = rng() % key_space;
    char buf[32];
    std::snprintf(buf, sizeof(buf), "tenant/%02llu/k%04llu",
                  static_cast<unsigned long long>(idx % 5),
                  static_cast<unsigned long long>(idx));
    return std::string(buf);
}

std::string make_val(std::mt19937_64& rng, uint64_t op_id) {
    const size_t len = 8 + static_cast<size_t>(rng() % 96);
    std::string out;
    out.reserve(len + 16);
    out.append("v" + std::to_string(op_id) + "_");
    while (out.size() < len) {
        out.push_back(static_cast<char>('a' + (rng() % 26)));
    }
    return out;
}

void verify_scan(const lsm::LSMDB& db, const Oracle& oracle, const lsm::Snapshot* snap) {
    auto it = db.new_iterator("", "", snap);
    auto oit = oracle.begin();
    for (; it.valid(); it.next()) {
        CHECK(oit != oracle.end());
        CHECK(it.key() == oit->first);
        CHECK(it.value() == oit->second);
        ++oit;
    }
    CHECK(oit == oracle.end());
}

void test_wal_crafted_batch_count_no_oom(const std::filesystem::path& dir) {
    const auto wal_path = dir / "crafted_wal.log";
    std::filesystem::create_directories(dir);
    std::string payload;
    lsm::coding::append_u8(payload, static_cast<uint8_t>(lsm::WalOp::kBatch));
    lsm::coding::append_u64(payload, 1);
    lsm::coding::append_u32(payload, 0xFFFFFFFFu);  // hostile batch count

    std::string record;
    lsm::coding::append_u32(record, static_cast<uint32_t>(payload.size()));
    lsm::coding::append_u32(record, lsm::coding::crc32(payload));
    record.append(payload);

    FILE* f = std::fopen(wal_path.c_str(), "wb");
    CHECK(f != nullptr);
    CHECK(std::fwrite(record.data(), 1, record.size(), f) == record.size());
    std::fclose(f);

    const auto stats = lsm::WriteAheadLog::replay(
        wal_path, [](lsm::WalOp, uint64_t, std::string_view, std::string_view) {});
    CHECK(stats.ops_replayed == 0);
    CHECK(stats.corrupted_tail_bytes == record.size());
}

void test_differential_model_check(const std::filesystem::path& dir) {
    lsm::DBOptions opts;
    opts.memtable_flush_bytes = 2048;   // force frequent rotations & L0 flushes
    opts.l0_compaction_trigger = 2;     // force frequent leveled compactions
    opts.max_sst_bytes = 4096;
    opts.block_cache_bytes = 64 * 1024;
    opts.async_flush = true;
    opts.sync_wal = false;

    auto db = lsm::LSMDB::open(dir, opts);
    Oracle oracle;
    std::vector<HeldSnapshot> snaps;
    std::mt19937_64 rng(0xC0FFEE2026ULL);
    constexpr size_t kKeySpace = 160;
    constexpr uint64_t kOps = 5000;

    for (uint64_t op = 1; op <= kOps; ++op) {
        const uint64_t roll = rng() % 100;
        if (roll < 42) {
            const std::string k = make_key(rng, kKeySpace);
            const std::string v = make_val(rng, op);
            db->put(k, v);
            oracle[k] = v;
        } else if (roll < 62) {
            const std::string k = make_key(rng, kKeySpace);
            db->del(k);
            oracle.erase(k);
        } else if (roll < 76) {
            lsm::WriteBatch wb;
            const size_t n = 1 + static_cast<size_t>(rng() % 6);
            for (size_t i = 0; i < n; ++i) {
                const std::string k = make_key(rng, kKeySpace);
                if ((rng() % 3) == 0) {
                    wb.del(k);
                    oracle.erase(k);
                } else {
                    const std::string v = make_val(rng, op * 10 + i);
                    wb.put(k, v);
                    oracle[k] = v;
                }
            }
            db->write(wb);
        } else if (roll < 90) {
            const std::string k = make_key(rng, kKeySpace);
            const auto got = db->get(k);
            const auto oit = oracle.find(k);
            if (oit == oracle.end()) {
                CHECK(!got.has_value());
            } else {
                CHECK(got.has_value() && *got == oit->second);
            }
        } else if (roll < 94) {
            if (snaps.size() < 4) {
                snaps.push_back(HeldSnapshot{db->snapshot(), oracle});
            } else {
                const size_t idx = static_cast<size_t>(rng() % snaps.size());
                verify_scan(*db, snaps[idx].state, &snaps[idx].snap);
                snaps.erase(snaps.begin() + static_cast<std::ptrdiff_t>(idx));
            }
        } else if (roll < 97) {
            db->compact_all();
        } else {
            // Reopen recovery check (snapshots cannot survive process reopen).
            snaps.clear();
            db.reset();
            db = lsm::LSMDB::open(dir, opts);
            verify_scan(*db, oracle, nullptr);
        }

        if (op % 500 == 0) {
            verify_scan(*db, oracle, nullptr);
            for (const auto& s : snaps) {
                verify_scan(*db, s.state, &s.snap);
            }
        }
    }

    // Final full compaction + reopen verification.
    db->compact_all();
    verify_scan(*db, oracle, nullptr);
    snaps.clear();
    db.reset();

    db = lsm::LSMDB::open(dir, opts);
    verify_scan(*db, oracle, nullptr);
}

}  // namespace

int main() {
    const auto base = std::filesystem::temp_directory_path() / "lsm_model_check_test";
    std::filesystem::remove_all(base);

    test_wal_crafted_batch_count_no_oom(base / "wal_fuzz");
    test_differential_model_check(base / "oracle");

    std::filesystem::remove_all(base);
    std::cout << "lsm_model_check_test: 5000-op oracle + crafted WAL fuzz PASSED\n";
    return 0;
}
