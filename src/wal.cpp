#include "lsm/wal.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <fstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "lsm/coding.hpp"

namespace lsm {
namespace {

void write_all(int fd, const char* data, size_t len) {
    size_t written = 0;
    while (written < len) {
        const ssize_t n = ::write(fd, data + written, len - written);
        if (n < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error("WAL write failed");
        }
        written += static_cast<size_t>(n);
    }
}

}  // namespace

WriteAheadLog::WriteAheadLog(std::filesystem::path path, bool sync_writes)
    : path_(std::move(path)), sync_writes_(sync_writes) {
    std::filesystem::create_directories(path_.parent_path());
    fd_ = ::open(path_.c_str(), O_CREAT | O_WRONLY | O_APPEND, 0644);
    if (fd_ < 0) {
        throw std::runtime_error("Failed to open WAL: " + path_.string());
    }
}

WriteAheadLog::~WriteAheadLog() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

void WriteAheadLog::append(WalOp op, std::string_view key, std::string_view value) {
    std::string payload;
    payload.reserve(1 + 4 + 4 + key.size() + value.size());
    coding::append_u8(payload, static_cast<uint8_t>(op));
    coding::append_u32(payload, static_cast<uint32_t>(key.size()));
    coding::append_u32(payload, static_cast<uint32_t>(value.size()));
    payload.append(key);
    payload.append(value);

    std::string record;
    record.reserve(8 + payload.size());
    coding::append_u32(record, static_cast<uint32_t>(payload.size()));
    coding::append_u32(record, coding::crc32(payload));
    record.append(payload);

    write_all(fd_, record.data(), record.size());
    if (sync_writes_) {
        sync();
    }
}

void WriteAheadLog::sync() {
    if (fd_ >= 0) {
        if (::fsync(fd_) != 0) {
            throw std::runtime_error("WAL fsync failed");
        }
    }
}

void WriteAheadLog::reset() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
    fd_ = ::open(path_.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd_ < 0) {
        throw std::runtime_error("Failed to reset WAL: " + path_.string());
    }
    if (sync_writes_) {
        sync();
    }
}

WalReplayStats WriteAheadLog::replay(const std::filesystem::path& path, const ReplayCallback& cb) {
    WalReplayStats stats;
    if (!std::filesystem::exists(path)) {
        return stats;
    }
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return stats;
    }
    const auto file_size = static_cast<size_t>(std::filesystem::file_size(path));
    std::string buf(file_size, '\0');
    if (file_size > 0) {
        in.read(buf.data(), static_cast<std::streamsize>(file_size));
    }

    size_t offset = 0;
    while (offset < buf.size()) {
        // Require at least the 8-byte header [payload_len:u32][crc32:u32].
        if (buf.size() - offset < 8) {
            stats.corrupted_tail_bytes = buf.size() - offset;
            break;
        }
        const uint32_t payload_len = coding::decode_u32(buf.data() + offset);
        const uint32_t stored_crc = coding::decode_u32(buf.data() + offset + 4);
        if (payload_len < 9 || buf.size() - (offset + 8) < payload_len) {
            stats.corrupted_tail_bytes = buf.size() - offset;
            break;
        }
        const char* payload = buf.data() + offset + 8;
        if (coding::crc32(payload, payload_len) != stored_crc) {
            stats.corrupted_tail_bytes = buf.size() - offset;
            break;
        }
        const uint8_t op_byte = static_cast<uint8_t>(payload[0]);
        const uint32_t klen = coding::decode_u32(payload + 1);
        const uint32_t vlen = coding::decode_u32(payload + 5);
        if ((op_byte != static_cast<uint8_t>(WalOp::kPut) && op_byte != static_cast<uint8_t>(WalOp::kDelete)) ||
            9ULL + klen + vlen != payload_len) {
            stats.corrupted_tail_bytes = buf.size() - offset;
            break;
        }
        std::string_view key(payload + 9, klen);
        std::string_view val(payload + 9 + klen, vlen);
        cb(static_cast<WalOp>(op_byte), key, val);
        ++stats.records_replayed;
        offset += 8 + payload_len;
    }
    return stats;
}

}  // namespace lsm
