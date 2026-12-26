# LSM Storage Engine

A zero-dependency embedded **C++20** Log-Structured Merge-Tree key-value storage engine inspired by LevelDB and RocksDB. Implements a CRC32-protected Write-Ahead Log with torn-tail crash recovery, probabilistic SkipList MemTable, immutable block-indexed SSTables with embedded Bloom filters, atomic `MANIFEST` persistence, and K-way merge leveled compaction.

## Architecture

```mermaid
flowchart TD
    Client["CLI / Caller"] --> Write["Write Path · WAL (CRC32) → SkipList MemTable"]
    Write --> Flush["MemTable Flush → Immutable L0 SSTable"]
    Flush --> Compact["K-Way Merge Leveled Compaction · L0 → L1 → L2"]
    Compact --> Manifest["Atomic MANIFEST (temp + fsync + rename)"]
    Client --> Read["Read Path · MemTable → L0 → Binary-Search L1/L2"]
    Read --> Bloom["Bloom Filter · Sparse Block Index · pread()"]
```

## Key Engineering Highlights

- **Write-Ahead Log (`src/wal.cpp`):** Append-only binary log (`[len][crc32][op][key_len][val_len][key][val]`) with IEEE CRC32 verification per record, optional `fsync` durability, WAL truncation after SSTable flush, and safe recovery that discards partial/corrupted tail writes on restart.
- **SkipList MemTable (`include/lsm/skiplist.hpp`):** Ordered probabilistic map supporting `O(log N)` writes/lookups, tombstone deletions, exact byte-usage accounting, and deterministic snapshot flushes.
- **SSTables & `pread()` (`src/sstable.cpp`):** Immutable sorted tables built from 4 KB CRC32-checked data blocks, binary-searched sparse block index, serialized Bloom filter metadata, and fixed footer. Cached read-only file descriptors with atomic `pread()` allow concurrent lock-free block reads without per-lookup `open`/`close` syscalls.
- **Bloom Filters (`include/lsm/bloom.hpp`):** Double-hashed bitsets (Kirsch–Mitzenmacher optimization, default `10 bits/key` ≈ `0.8%` false-positive rate) checked before any data block read.
- **Leveled Compaction & `MANIFEST` (`src/db.cpp`):** Multi-level storage (`L0` overlapping, `L1`–`L2` sorted non-overlapping) using a min-heap K-way merge to drop shadowed versions and reclaim tombstones at the bottom level, committed atomically via temp file + `fsync` + `rename`.
- **Concurrency & Safety:** Thread-safe reads and writes via `std::shared_mutex`, built strictly with `-Wall -Wextra -Wpedantic -Wshadow`, and verified under AddressSanitizer and UndefinedBehaviorSanitizer in CI.

## Benchmarks

Measured on **Apple M3** (`arm64-apple-darwin27.2.0`), Apple Clang 21.0.0, C++20 `Release` (`50,000` keys, `128 B` values, `10 bits/key` Bloom filter).

| Workload | Result | Detail |
| --- | ---: | --- |
| Sequential writes (`50K` keys) | **`204,312 ops/s`** | `27.28 MB/s` (WAL + SkipList + SSTable flush) |
| Random overwrites & deletes (`40K` ops) | **`138,996 ops/s`** | `287.8 ms` total |
| Leveled compaction | **`33.44%` reclaimed** | `8.68 MB → 5.78 MB` in `48.9 ms` |
| Missing-key reads — Bloom OFF | `122,895 ops/s` | `p50 = 9.96 µs` · `15,970` blocks read |
| Missing-key reads — Bloom ON | **`6,865,086 ops/s`** | `p50 = 0.04 µs` · `131` blocks read (`99.2%` skipped, **55.9× faster**) |
| Live-key point reads (`pread`) | **`88,067 ops/s`** | `p50 = 10.17 µs` · `p99 = 16.21 µs` |
| Range scan (`50K` keys, `pread`) | **`2,362,572 keys/s`** | `21.2 ms` total |

### `ifstream` vs. Cached `fd` + `pread()`

Replacing per-read `std::ifstream` open/seek/close with a cached read-only descriptor and atomic `pread()` doubled read and scan throughput:

| Workload | `std::ifstream` | Cached `fd` + `pread()` | Gain |
| --- | ---: | ---: | ---: |
| Live-key point reads | `41,881 ops/s` (`p50 = 23.38 µs`) | **`88,067 ops/s`** (`p50 = 10.17 µs`) | **2.10×** |
| Range scan (`50K` keys) | `1,087,344 keys/s` | **`2,362,572 keys/s`** | **2.17×** |
| Missing-key reads (Bloom OFF) | `52,686 ops/s` (`p50 = 22.92 µs`) | **`122,895 ops/s`** (`p50 = 9.96 µs`) | **2.33×** |
| Missing-key reads (Bloom ON) | `4,278,189 ops/s` | **`6,865,086 ops/s`** | **1.60×** |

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

Commands: `put <key> <val>`, `get <key>`, `del <key>`, `scan [start] [end]`, `compact`, `stats`, `quit`.

## Test Coverage

`tests/lsm_tests.cpp` uses an always-on `CHECK` macro (active in both Debug and Release builds) covering:
- SkipList ordering, overwrites, and tombstone markers
- Bloom filter zero-false-negative guarantee, binary round-trip, and empirical FPR (`< 2.5%`)
- WAL crash recovery with appended torn/corrupted tail bytes and post-repair durability
- Multi-flush leveled compaction, space reclamation, `MANIFEST` reopen, and bounded range scans
- Concurrent multi-threaded reader/writer stress test

## License

MIT — see [LICENSE](LICENSE).
