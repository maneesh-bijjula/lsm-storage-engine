#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <string>
#include <string_view>

namespace lsm {

enum class WalOp : uint8_t {
    kPut = 1,
    kDelete = 2,
};

struct WalReplayStats {
    size_t records_replayed = 0;
    size_t corrupted_tail_bytes = 0;
};

// Append-only Write-Ahead Log with IEEE CRC32 integrity checks per record.
// Record layout: [payload_len:u32][crc32:u32][op:u8][key_len:u32][val_len:u32][key][val]
class WriteAheadLog {
public:
    explicit WriteAheadLog(std::filesystem::path path, bool sync_writes = false);
    ~WriteAheadLog();

    WriteAheadLog(const WriteAheadLog&) = delete;
    WriteAheadLog& operator=(const WriteAheadLog&) = delete;

    void append(WalOp op, std::string_view key, std::string_view value);
    void sync();
    void reset();  // Truncates WAL after MemTable is safely flushed to SSTable.

    using ReplayCallback = std::function<void(WalOp, std::string_view, std::string_view)>;
    static WalReplayStats replay(const std::filesystem::path& path, const ReplayCallback& cb);

    const std::filesystem::path& path() const { return path_; }

private:
    std::filesystem::path path_;
    bool sync_writes_ = false;
    int fd_ = -1;
};

}  // namespace lsm
