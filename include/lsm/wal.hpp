#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <string>
#include <string_view>

#include "lsm/write_batch.hpp"

namespace lsm {

enum class WalOp : uint8_t {
    kPut = 1,
    kDelete = 2,
    kBatch = 3,
};

struct WalReplayStats {
    size_t records_replayed = 0;
    size_t ops_replayed = 0;
    size_t corrupted_tail_bytes = 0;
    uint64_t max_seq = 0;
};

// Append-only Write-Ahead Log with IEEE CRC32 integrity checks per record.
// Record layout:  [payload_len:u32][crc32:u32][payload]
// Single payload: [op:u8][seq:u64][klen:u32][vlen:u32][key][val]
// Batch payload:  [kBatch:u8][base_seq:u64][count:u32] { [op:u8][klen:u32][vlen:u32][key][val] }*
class WriteAheadLog {
public:
    explicit WriteAheadLog(std::filesystem::path path, bool sync_writes = false);
    ~WriteAheadLog();

    WriteAheadLog(const WriteAheadLog&) = delete;
    WriteAheadLog& operator=(const WriteAheadLog&) = delete;

    void append(WalOp op, uint64_t seq, std::string_view key, std::string_view value);
    void append_batch(uint64_t base_seq, const WriteBatch& batch);
    void sync();
    void reset();

    using ReplayCallback = std::function<void(WalOp, uint64_t seq, std::string_view key, std::string_view val)>;
    static WalReplayStats replay(const std::filesystem::path& path, const ReplayCallback& cb);

    static void fsync_directory(const std::filesystem::path& dir);

    const std::filesystem::path& path() const { return path_; }

private:
    void write_framed(const std::string& payload);

    std::filesystem::path path_;
    bool sync_writes_ = false;
    int fd_ = -1;
};

}  // namespace lsm
