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

void WriteAheadLog::fsync_directory(const std::filesystem::path& dir) {
    if (dir.empty()) return;
    const int dfd = ::open(dir.c_str(), O_RDONLY);
    if (dfd >= 0) {
        (void)::fsync(dfd);
        ::close(dfd);
    }
}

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

void WriteAheadLog::write_framed(const std::string& payload) {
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

void WriteAheadLog::append(WalOp op, uint64_t seq, std::string_view key, std::string_view value) {
    std::string payload;
    payload.reserve(1 + 8 + 4 + 4 + key.size() + value.size());
    coding::append_u8(payload, static_cast<uint8_t>(op));
    coding::append_u64(payload, seq);
    coding::append_u32(payload, static_cast<uint32_t>(key.size()));
    coding::append_u32(payload, static_cast<uint32_t>(value.size()));
    payload.append(key);
    payload.append(value);
    write_framed(payload);
}

void WriteAheadLog::append_batch(uint64_t base_seq, const WriteBatch& batch) {
    if (batch.empty()) return;
    std::string payload;
    payload.reserve(1 + 8 + 4 + batch.size() * 32);
    coding::append_u8(payload, static_cast<uint8_t>(WalOp::kBatch));
    coding::append_u64(payload, base_seq);
    coding::append_u32(payload, static_cast<uint32_t>(batch.size()));
    for (const auto& entry : batch.entries()) {
        coding::append_u8(payload, entry.is_delete ? static_cast<uint8_t>(WalOp::kDelete)
                                                   : static_cast<uint8_t>(WalOp::kPut));
        coding::append_u32(payload, static_cast<uint32_t>(entry.key.size()));
        coding::append_u32(payload, static_cast<uint32_t>(entry.value.size()));
        payload.append(entry.key);
        payload.append(entry.value);
    }
    write_framed(payload);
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
        if (buf.size() - offset < 8) {
            stats.corrupted_tail_bytes = buf.size() - offset;
            break;
        }
        const uint32_t payload_len = coding::decode_u32(buf.data() + offset);
        const uint32_t stored_crc = coding::decode_u32(buf.data() + offset + 4);
        if (payload_len < 13 || buf.size() - (offset + 8) < payload_len) {
            stats.corrupted_tail_bytes = buf.size() - offset;
            break;
        }
        const char* payload = buf.data() + offset + 8;
        if (coding::crc32(payload, payload_len) != stored_crc) {
            stats.corrupted_tail_bytes = buf.size() - offset;
            break;
        }

        const uint8_t op_byte = static_cast<uint8_t>(payload[0]);
        const uint64_t seq = coding::decode_u64(payload + 1);

        if (op_byte == static_cast<uint8_t>(WalOp::kBatch)) {
            const uint32_t count = coding::decode_u32(payload + 9);
            const char* p = payload + 13;
            const char* end = payload + payload_len;
            // Guard reserve() against crafted/corrupt batch counts before decoding.
            if (static_cast<uint64_t>(count) > static_cast<uint64_t>(end - p) / 9ULL) {
                stats.corrupted_tail_bytes = buf.size() - offset;
                break;
            }
            // Validate the entire batch before applying any entry (strict atomicity).
            struct Decoded {
                WalOp op;
                uint64_t seq;
                std::string_view key;
                std::string_view val;
            };
            std::vector<Decoded> decoded;
            decoded.reserve(count);
            bool ok = true;
            for (uint32_t i = 0; i < count; ++i) {
                if (static_cast<size_t>(end - p) < 9) {
                    ok = false;
                    break;
                }
                const uint8_t sub_op = static_cast<uint8_t>(p[0]);
                const uint32_t klen = coding::decode_u32(p + 1);
                const uint32_t vlen = coding::decode_u32(p + 5);
                p += 9;
                if ((sub_op != static_cast<uint8_t>(WalOp::kPut) && sub_op != static_cast<uint8_t>(WalOp::kDelete)) ||
                    static_cast<size_t>(end - p) < static_cast<size_t>(klen) + static_cast<size_t>(vlen)) {
                    ok = false;
                    break;
                }
                decoded.push_back(Decoded{
                    static_cast<WalOp>(sub_op),
                    seq + i,
                    std::string_view(p, klen),
                    std::string_view(p + klen, vlen),
                });
                p += static_cast<size_t>(klen) + static_cast<size_t>(vlen);
            }
            if (!ok || p != end) {
                stats.corrupted_tail_bytes = buf.size() - offset;
                break;
            }
            for (const auto& d : decoded) {
                cb(d.op, d.seq, d.key, d.val);
                if (d.seq > stats.max_seq) stats.max_seq = d.seq;
                ++stats.ops_replayed;
            }
        } else if (op_byte == static_cast<uint8_t>(WalOp::kPut) || op_byte == static_cast<uint8_t>(WalOp::kDelete)) {
            if (payload_len < 17) {
                stats.corrupted_tail_bytes = buf.size() - offset;
                break;
            }
            const uint32_t klen = coding::decode_u32(payload + 9);
            const uint32_t vlen = coding::decode_u32(payload + 13);
            if (17ULL + klen + vlen != payload_len) {
                stats.corrupted_tail_bytes = buf.size() - offset;
                break;
            }
            std::string_view key(payload + 17, klen);
            std::string_view val(payload + 17 + klen, vlen);
            cb(static_cast<WalOp>(op_byte), seq, key, val);
            if (seq > stats.max_seq) stats.max_seq = seq;
            ++stats.ops_replayed;
        } else {
            stats.corrupted_tail_bytes = buf.size() - offset;
            break;
        }

        ++stats.records_replayed;
        offset += 8 + payload_len;
    }
    return stats;
}

}  // namespace lsm
