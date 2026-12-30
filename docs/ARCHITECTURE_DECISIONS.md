# Architecture Decision Records (ADRs)

## ADR-001: Zero-Dependency C++20 Storage Engine
- **Decision:** Implement the entire LSM-Tree (`SkipList`, `WriteAheadLog`, `SSTable`, `BloomFilter`, `BlockCache`, `DBIterator`, `WriteBatch`, `CRC32`) using only the C++20 standard library and POSIX file I/O (`open`/`write`/`pread`/`fsync`/`rename`).
- **Why:** Eliminates external build dependencies, ensures clean cross-platform compilation under strict `-Wall -Wextra -Wpedantic -Wshadow`, and enables straightforward ASan/UBSan/TSan verification across Linux and macOS.

## ADR-002: Immutable MemTable Rotation & Strict Lock Ordering
- **Decision:** Swap full active MemTables to `imm_memtable_` and rotate `wal.log` → `wal.imm.log` in `O(1)` time, offloading SSTable serialization and leveled compaction onto a dedicated background thread with strict lock ordering (`compact_mu_` / `bg_mu_` → `mu_`).
- **Why:** Avoids blocking foreground writes during compaction I/O while guaranteeing deadlock freedom under ThreadSanitizer. Backpressure pauses writers only if `imm_memtable_` is still flushing when the next MemTable fills.

## ADR-003: Prefix-Compressed `LSMTABL2` SSTables with Double-Hashed Bloom Filters
- **Decision:** Store sorted `(key, seq, tombstone, value)` records in 4 KB CRC32-framed blocks with shared-prefix key compression, binary-searched sparse block indexes, double-hashed Bloom filters (`10 bits/key`), cached read-only file descriptors using atomic `pread()`, and strict bounds validation on open.
- **Why:** Reclaims **41.95%** of disk space on shared-prefix keys while skipping **99.1%** of disk block reads on missing-key lookups (**50.5×** faster in Release benchmarks) and keeping concurrent reads lock-free at the OS fd layer.

## ADR-004: MVCC `(key ASC, seq DESC)` Ordering & Snapshot Compaction Pinning
- **Decision:** Assign monotonically increasing sequence numbers persisted in `MANIFEST`, store versions in `(key ASC, seq DESC)` order, and track active RAII `Snapshot` handles in an ordered refcount map so compaction never drops versions or tombstones visible to live readers.
- **Why:** Enables lock-light point-in-time reads and consistent multi-SSTable scans without pausing concurrent writers.

## ADR-005: Atomic `kBatch` WAL Framing & Verified Durability
- **Decision:** Frame multi-key `WriteBatch` commits inside a single IEEE CRC32-protected `kBatch` record validated completely (including crafted-count overflow bounds before `reserve()`) before replay; persist `MANIFEST` and SSTables via `write → flush → fsync → rename → fsync(dir)`, throwing immediately on flush or `fsync` failure.
- **Why:** Guarantees strict all-or-nothing batch recovery and prevents silent truncation or corrupt-tail OOM crashes on power loss or adversarial files.

## ADR-006: `fork()` + `SIGKILL` Crash Recovery & Differential Model Checking
- **Decision:** Pair unit tests with both a real child-process `fork()` + `SIGKILL` (`kill -9`) crash harness (`tests/crash_test.cpp`) and a deterministic 5,000-op differential model-checking fuzz test (`tests/model_check_test.cpp`) comparing `LSMDB` byte-for-byte against an in-memory `std::map` MVCC oracle across writes, deletes, batches, snapshots, compactions, range scans, and reopens.
- **Why:** In-process exception tests cannot catch missing `fsync`s, WAL ordering bugs, or subtle MVCC shadowing edge cases across compaction boundaries; running both suites under ASan/UBSan and TSan catches memory, race, and durability defects before merge.
