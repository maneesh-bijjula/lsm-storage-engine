# LSM Storage Engine

A zero-dependency embedded **C++20** Log-Structured Merge-Tree key-value storage engine inspired by LevelDB and RocksDB. Implements a CRC32 Write-Ahead Log with WAL rotation, atomic `WriteBatch` commits, and crash recovery; an immutable MemTable with background flush and leveled compaction; MVCC point-in-time snapshots and a lazy streaming `DBIterator`; prefix-compressed Bloom-filtered SSTables with `pread()` and an LRU block cache; a real `fork()` + `SIGKILL` crash-recovery harness; and a 5,000-op differential MVCC model-checking fuzz suite.

![LSM Storage Engine benchmark dashboard showing Bloom filter 50.5x speedup, LRU block cache 45x speedup, prefix compaction savings, range scan throughput, and correctness test results](docs/screenshots/benchmarks.png)

## Architecture

```mermaid
flowchart TD
    Client["CLI / Caller"] --> Write["Write Path · WriteBatch / Put / Del → WAL (CRC32) → SkipList MemTable"]
    Write --> Rotate["O(1) MemTable Swap + WAL Rotation (wal.imm.log)"]
    Rotate --> BG["Background Worker · Async L0 Flush & Leveled Compaction (L0 → L1 → L2)"]
    BG --> Manifest["Atomic MANIFEST + Directory fsync()"]
    Client --> Read["Read Path · MemTable → Imm MemTable → L0 → Binary-Search L1/L2"]
    Read --> Cache["Bloom Filter → Sparse Index → LRU Block Cache → pread()"]
    Read --> Iter["Lazy Streaming DBIterator (1 block/SSTable on demand)"]
```

## Key Engineering Highlights

- **Immutable MemTable & Async Compaction (`src/db.cpp`):** Rotates full MemTables to `imm_memtable_` and `wal.log` → `wal.imm.log` in `O(1)` time, offloading SSTable serialization, `fsync()`, and K-way merge leveled compaction (`L0` overlapping → `L1/L2` non-overlapping) onto a dedicated background thread with strict lock ordering (`compact_mu_` / `bg_mu_` → `mu_`) and backpressure. Crash recovery replays `wal.imm.log` before `wal.log`.
- **Lazy Streaming MVCC `Iterator` (`include/lsm/iterator.hpp`):** Min-heap K-way merge cursor decoding only one 4 KB block per SSTable at a time, skipping tombstones and shadowed versions on the fly so early-stop queries (e.g., `LIMIT 100`) never materialize the full range.
- **MVCC & Point-in-Time Snapshots (`include/lsm/db.hpp`):** Monotonic sequence numbers persisted in `MANIFEST` with `(key ASC, seq DESC)` ordering. RAII `Snapshot` handles pin historical versions and prevent compaction from purging shadowed values or tombstones visible to active readers.
- **Atomic `WriteBatch` & Crash-Safe WAL (`include/lsm/write_batch.hpp`, `src/wal.cpp`):** Append-only binary log with per-record IEEE CRC32 checksums. Multi-key batches frame as a single `kBatch` record validated completely before replay for strict all-or-nothing durability.
- **Prefix-Compressed `LSMTABL2` SSTables (`src/sstable.cpp`):** 4 KB CRC32-checked data blocks with shared-prefix key compression, binary-searched sparse block index, double-hashed Bloom filters (`10 bits/key` ≈ `0.72%` measured FPR), cached read-only file descriptors using atomic `pread()`, overflow/bounds validation on open, and directory `fsync()` after atomic `rename`.
- **Fixed-Byte LRU Block Cache (`include/lsm/block_cache.hpp`):** Thread-safe byte-bounded LRU cache storing decoded SSTable blocks (`hits`, `misses`, `evictions`, `used_bytes`).
- **Sanitizer-Verified Cross-Platform CI:** Strict `-Wall -Wextra -Wpedantic -Wshadow` with zero external dependencies, tested under **Release** (Ubuntu & macOS), **ASan + UBSan**, and **ThreadSanitizer (TSan)**.

## Benchmarks

Apple M3 (`arm64-apple-darwin27.2.0`), Apple Clang 21.0.0, C++20 `Release` (`50,000` keys with shared tenant/service prefix, `128 B` values, `10 bits/key` Bloom filter, `8 MB` LRU block cache).

| Workload | Result | Detail |
| --- | ---: | --- |
| Sequential writes (`50K` keys) | **`159,134 ops/s`** | `25.34 MB/s` (`314.2 ms`) |
| Atomic `WriteBatch` (`100` ops/batch) | **`253,364 ops/s`** | `78.9 ms` total |
| Compaction + prefix compression | **`41.95%` reclaimed** | `10.18 MB → 5.91 MB` in `40.3 ms` (`0.93×` of `6.37 MB` raw data) |
| Missing-key reads — Bloom OFF | `111,896 ops/s` | `p50 = 10.88 µs` · `15,958` blocks read |
| Missing-key reads — Bloom ON | **`5,652,579 ops/s`** | `p50 = 0.08 µs` · `141` blocks read (`99.1%` skipped, **50.5× faster**) |
| Hot-key reads — Block Cache OFF | `87,767 ops/s` | `p50 = 10.83 µs` · `p99 = 18.79 µs` |
| Hot-key reads — Block Cache ON | **`3,945,892 ops/s`** | `p50 = 0.21 µs` · `p99 = 0.33 µs` (**45.0× faster**) |
| Range scan (`50K` keys, lazy `DBIterator`) | **`9,935,092 keys/s`** | `5.03 ms` total |
| Streaming `DBIterator` (`LIMIT 100` of `10K`) | **`8.23 µs/query`** | Decodes only blocks needed |

*Note on write tail latency:* With a small `256 KB` MemTable under unthrottled single-threaded writes, `p50` stays `3.17 µs` (`p99 = 17.12 µs`), though APFS `fsync` on the prior SSTable triggers occasional backpressure stalls (`max = 17.3 ms`) when `imm_memtable_` is still flushing. Larger production MemTables (`4–64 MB`) amortize those flushes.

## Production Artifacts & Engineering Decisions

- **Architecture Decision Records:** [docs/ARCHITECTURE_DECISIONS.md](docs/ARCHITECTURE_DECISIONS.md) (6 ADRs covering zero-dep C++20 design, strict lock ordering, `LSMTABL2` prefix compression + Bloom filters, MVCC snapshot pinning, atomic `kBatch` durability with overflow/fsync verification, and `fork()+SIGKILL` + differential model checking).
- **CI Matrix & Tag Releases:** GitHub Actions verifies **Ubuntu Release**, **Ubuntu ASan+UBSan**, **Ubuntu TSan**, and **macOS Release** on `main`, PRs, and `v*` semver tags.

## Build, Test & CLI

```bash
git clone https://github.com/maneesh-bijjula/lsm-storage-engine.git
cd lsm-storage-engine

# Release build, unit + SIGKILL crash tests, and benchmark
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure -V
./build/lsm_bench

# Sanitizers (ASan+UBSan or ThreadSanitizer)
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DLSM_ENABLE_SANITIZERS=ON
cmake --build build-asan --parallel && ctest --test-dir build-asan --output-on-failure

cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DLSM_ENABLE_TSAN=ON
cmake --build build-tsan --parallel && ctest --test-dir build-tsan --output-on-failure
```

Interactive CLI:

```bash
./build/lsm_cli ./data/demo
```

Or run the published container package without building locally:

```bash
docker run --rm -it ghcr.io/maneesh-bijjula/lsm-storage-engine:latest
docker run --rm --entrypoint lsm_bench ghcr.io/maneesh-bijjula/lsm-storage-engine:latest
```

Commands: `put <k> <v>`, `get <k>`, `del <k>`, `scan [start] [end]`, `snap`, `gets <id> <k>`, `dropsnap <id>`, `compact`, `stats`, `quit`.

## Test Coverage

`tests/lsm_tests.cpp` (10 tests using always-on `CHECK` assertions in both Debug and Release) + `tests/crash_test.cpp` + `tests/model_check_test.cpp`:
- **Differential MVCC model-checking fuzz test (`tests/model_check_test.cpp`):** executes **5,000 randomized operations** (`put`, `del`, multi-key `WriteBatch`, `Snapshot`, `get`, `compact_all`, close + reopen, and full `DBIterator` scans) against an in-memory `std::map` oracle, plus a crafted valid-CRC `kBatch` (`count = 0xFFFFFFFF`) replay test verifying zero OOM/crash.
- **Real `fork()` + `SIGKILL` (`kill -9`) crash test:** kills a child process mid-flight during concurrent `WriteBatch` transactions and async flushes, reopens the DB, and verifies 100/100 checkpointed keys, **696+ intact atomic batches** (zero half-applied transactions), and healthy post-recovery writes.
- MVCC SkipList ordering, Bloom filter FPR (`0.72%`), LRU BlockCache eviction, WAL torn-tail repair, torn `WriteBatch` rejection, `Snapshot` survival across flush/compaction, corrupted SSTable rejection, concurrent reader/writer/snapshot stress test, and lazy streaming `DBIterator` + async background flush.

## License

MIT — see [LICENSE](LICENSE).
