#include <sys/wait.h>
#include <unistd.h>

#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>

#include "lsm/db.hpp"

namespace fs = std::filesystem;

#define CHECK(cond)                                                                             \
    do {                                                                                        \
        if (!(cond)) {                                                                          \
            std::cerr << "CRASH TEST FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond "\n"; \
            std::exit(1);                                                                       \
        }                                                                                       \
    } while (0)

int main() {
    const fs::path dir = fs::temp_directory_path() / "lsm_sigkill_crash_test";
    fs::remove_all(dir);
    fs::create_directories(dir);

    // Pipe lets the child signal once the durable checkpoint & active writes begin.
    int ready_pipe[2];
    CHECK(::pipe(ready_pipe) == 0);

    const pid_t pid = ::fork();
    CHECK(pid >= 0);

    if (pid == 0) {
        ::close(ready_pipe[0]);
        lsm::DBOptions opts;
        opts.memtable_flush_bytes = 8 * 1024;  // Trigger frequent async WAL rotation + bg flush.
        opts.l0_compaction_trigger = 3;
        opts.sync_wal = true;
        opts.async_flush = true;
        auto db = lsm::LSMDB::open(dir, opts);

        // Phase 1: guaranteed durable checkpoint before signaling parent.
        for (int i = 0; i < 100; ++i) {
            db->put("ckpt:" + std::to_string(i), "durable-" + std::to_string(i));
        }
        db->flush();
        const char sig = 'R';
        (void)::write(ready_pipe[1], &sig, 1);
        ::close(ready_pipe[1]);

        // Phase 2: hammer atomic WriteBatch transactions & flushes until killed by SIGKILL.
        for (int i = 0; i < 200000; ++i) {
            lsm::WriteBatch batch;
            const std::string v = "txn-" + std::to_string(i);
            batch.put("tx:" + std::to_string(i) + ":a", v);
            batch.put("tx:" + std::to_string(i) + ":b", v);
            db->write(batch);
        }
        _exit(0);
    }

    ::close(ready_pipe[1]);
    char ready = 0;
    CHECK(::read(ready_pipe[0], &ready, 1) == 1);
    ::close(ready_pipe[0]);

    // Let child run concurrently with background flushes & compactions, then kill -9 mid-flight!
    ::usleep(35000);
    CHECK(::kill(pid, SIGKILL) == 0);
    int status = 0;
    CHECK(::waitpid(pid, &status, 0) == pid);

    // Reopen database after SIGKILL and validate invariants.
    lsm::DBOptions reopen_opts;
    reopen_opts.async_flush = true;
    auto recovered = lsm::LSMDB::open(dir, reopen_opts);

    // 1. Every checkpointed key must be intact.
    for (int i = 0; i < 100; ++i) {
        const auto got = recovered->get("ckpt:" + std::to_string(i));
        CHECK(got.has_value() && *got == "durable-" + std::to_string(i));
    }

    // 2. Every atomic WriteBatch must be all-or-nothing (no half-applied tx:i:a / tx:i:b).
    int verified_batches = 0;
    int max_probe = 5000;
    for (int i = 0; i < max_probe; ++i) {
        const auto a = recovered->get("tx:" + std::to_string(i) + ":a");
        const auto b = recovered->get("tx:" + std::to_string(i) + ":b");
        CHECK(a.has_value() == b.has_value());
        if (a.has_value()) {
            const std::string expected = "txn-" + std::to_string(i);
            CHECK(*a == expected && *b == expected);
            ++verified_batches;
        }
    }

    // 3. Database must accept new durable writes cleanly after recovery.
    recovered->put("post_crash", "healthy");
    recovered->flush();
    recovered.reset();

    auto reopened_again = lsm::LSMDB::open(dir, reopen_opts);
    CHECK(reopened_again->get("post_crash") == "healthy");

    fs::remove_all(dir);
    std::cout << "[PASS] fork_sigkill_crash_recovery (checkpoint=100, atomic_batches_intact="
              << verified_batches << ")\n";
    return 0;
}
