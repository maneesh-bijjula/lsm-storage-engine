# LSM Storage Engine

A zero-dependency embedded **C++20** Log-Structured Merge-Tree key-value storage engine inspired by LevelDB and RocksDB. Implements a CRC32 Write-Ahead Log with atomic `WriteBatch` commits and torn-tail crash recovery, MVCC point-in-time snapshots, an ordered SkipList MemTable, prefix-compressed SSTables with embedded Bloom filters, a fixed-byte LRU block cache, atomic `MANIFEST` persistence, and snapshot-safe leveled compaction.

## Architecture

```mermaid
flowchart TD
    Client["CLI / Caller"] --> Write["Write Path · WriteBatch / Put / Del → WAL (CRC32) → MVCC SkipList"]
    Write --> Flush["Flush → Prefix-Compressed L0 SSTable (LSMTABL2)"]
    Flush --> Compact["Snapshot-Safe K-Way Merge Compaction · L0 → L1 → L2"]
    Compact --> Manifest["Atomic MANIFEST + Directory fsync()"]
    Client --> Read["Read Path · Snapshot Seq → MemTable → L0 → Binary-Search L1/L2"]
    Read --> Cache["Bloom Filter → Sparse Block Index → LRU Block Cache → pread()"]
```

## Key Engineering Highlights

- **MVCC & Point-in-Time Snapshots (`include/lsm/db.hpp`, `src/db.cpp`):** Monotonic sequence numbers persisted in `MANIFEST` with `(key ASC, seq DESC)` ordering across the SkipList MemTable and SSTables. RAII `Snapshot` handles pin historical versions and prevent leveled compaction from reclaiming shadowed values or tombstones visible to active readers.
- **Atomic `WriteBatch` & Crash-Safe WAL (`include/lsm/write_batch.hpp`, `src/wal.cpp`):** Append-only binary log with per-record IEEE CRC32 checksums. Multi-key batches serialize as a single framed record (`kBatch`), validated completely before replay so mid-batch crashes are all-or-nothing. Directory `fsync()` runs after every atomic `rename` for POSIX durability.
- **Prefix-Compressed SSTables (`LSMTABL2`, `src/sstable.cpp`):** Immutable 4 KB CRC32-checked data blocks with shared-prefix key compression, binary-searched sparse block index, serialized Bloom filter (`10 bits/key` ≈ `0.8%` FPR), cached read-only descriptors using atomic `pread()`, and strict overflow/bounds validation on open.
- **Fixed-Byte LRU Block Cache (`include/lsm/block_cache.hpp`):** Thread-safe byte-bounded doubly-linked-list LRU cache storing decoded SSTable blocks (`hits`, `misses`, `evictions`, `used_bytes`), cutting repeated hot-key reads to sub-microsecond latency.
- **Snapshot-Safe Leveled Compaction:** Min-heap K-way merge (`L0` overlapping → `L1/L2` non-overlapping) preserving all versions newer than the oldest active snapshot and purging tombstones only at the bottom level when safe.
- **Concurrency & Safety:** Thread-safe reads and writes via `std::shared_mutex`, zero external dependencies, strict `-Wall -Wextra -Wpedantic -Wshadow`, and cross-platform CI including AddressSanitizer and UndefinedBehaviorSanitizer.

## Benchmarks

Apple M3 (`arm64-apple-darwin27.2.0`), Apple Clang 21.0.0, C++20 `Release` (`50,000` keys with shared tenant/service prefix, `128 B` values, `10 bits/key` Bloom filter, `8 MB` LRU block cache).

| Workload | Result | Detail |
| --- | ---: | --- |
| Sequential writes (`50K` keys) | **`164,962 ops/s`** | `26.27 MB/s` (WAL + MVCC SkipList + flush) |
| Atomic `WriteBatch` (`100` ops/batch) | **`341,015 ops/s`** | `2.07×` faster than individual writes |
| Prefix compression + compaction | **`35.0%` reclaimed** | `9.09 MB → 5.91 MB` in `26.9 ms` (`0.93×` of `6.37 MB` raw live data) |
| Missing-key reads — Bloom OFF | `104,130 ops/s` | `p50 = 10.83 µs` · `15,958` blocks read |
| Missing-key reads — Bloom ON | **`5,336,239 ops/s`** | `p50 = 0.08 µs` · `141` blocks read (`99.1%` skipped, **51.2× faster**) |
| Hot-key reads — Block Cache OFF | `92,115 ops/s` | `p50 = 10.75 µs` · `p99 = 13.75 µs` |
| Hot-key reads — Block Cache ON | **`4,132,445 ops/s`** | `p50 = 0.21 µs` · `p99 = 0.29 µs` (`99.9%` hit rate, **44.9× faster**) |
| Range scan (`50K` keys, warm cache) | **`4,407,001 keys/s`** | `11.35 ms` total |

## Build, Test & CLI

```bash
git clone https://github.com/maneesh-bijjula/lsm-storage-engine.git
cd lsm-storage-engine

# Release build, tests, and benchmark
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
./build/lsm_bench

# AddressSanitizer + UndefinedBehaviorSanitizer build
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DLSM_ENABLE_SANITIZERS=ON
cmake --build build-asan --parallel
ctest --test-dir build-asan --output-on-failure
```

Interactive CLI:

```bash
./build/lsm_cli ./data/demo
```

Commands: `put <k> <v>`, `get <k>`, `del <k>`, `scan [start] [end]`, `snap`, `gets <id> <k>`, `dropsnap <id>`, `compact`, `stats`, `quit`.

## Test Coverage

`tests/lsm_tests.cpp` runs 9 tests using an always-on `CHECK` macro (active in both Debug and Release):
- MVCC SkipList `(key ASC, seq DESC)` ordering and tombstones
- Bloom filter zero false negatives, binary round-trip, and empirical FPR (`< 2.5%`)
- Fixed-byte LRU BlockCache hit, miss, and eviction accounting
- WAL crash recovery with appended torn/corrupted tail bytes and post-repair durability
- Atomic `WriteBatch` commit and truncated mid-batch recovery (all-or-nothing)
- Point-in-time `Snapshot` isolation across overwrites, deletes, flushes, and leveled compaction
- Multi-flush leveled compaction, space reclamation, `MANIFEST` reopen, and bounded range scans
- Corrupted SSTable footer magic and data-block CRC rejection
- Concurrent multi-threaded readers, writers, and snapshots stress test

## License

MIT — see [LICENSE](LICENSE).
