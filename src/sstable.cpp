#include "lsm/sstable.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <fstream>
#include <memory>
#include <stdexcept>

#include "lsm/coding.hpp"

namespace lsm {
namespace {

void pread_exact(int fd, char* dst, size_t len, uint64_t offset) {
    size_t got = 0;
    while (got < len) {
        const ssize_t n = ::pread(fd, dst + got, len - got, static_cast<off_t>(offset + got));
        if (n < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error("SSTable pread failed");
        }
        if (n == 0) {
            throw std::runtime_error("SSTable unexpected EOF");
        }
        got += static_cast<size_t>(n);
    }
}

void write_block_payload(std::ofstream& out, const std::string& payload, uint64_t& cursor, uint32_t& out_size) {
    std::string frame;
    frame.reserve(4 + payload.size());
    coding::append_u32(frame, coding::crc32(payload));
    frame.append(payload);
    out.write(frame.data(), static_cast<std::streamsize>(frame.size()));
    if (!out) {
        throw std::runtime_error("SSTable write failed");
    }
    out_size = static_cast<uint32_t>(frame.size());
    cursor += frame.size();
}

}  // namespace

void SSTable::write_from_entries(
    const std::filesystem::path& path,
    const std::vector<SSTableRecord>& sorted_entries,
    uint32_t bloom_bits_per_key) {
    if (sorted_entries.empty()) {
        throw std::runtime_error("Cannot write empty SSTable");
    }
    std::filesystem::create_directories(path.parent_path());
    std::filesystem::path tmp_path = path;
    tmp_path += ".tmp";

    std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
    if (!out) {
        throw std::runtime_error("Failed to create SSTable: " + tmp_path.string());
    }

    std::vector<BlockIndexEntry> index;
    std::vector<std::string> all_keys;
    all_keys.reserve(sorted_entries.size());

    std::string block_buf;
    std::string block_max_key;
    uint64_t cursor = 0;

    auto flush_block = [&] {
        if (block_buf.empty()) return;
        const uint64_t offset = cursor;
        uint32_t size = 0;
        write_block_payload(out, block_buf, cursor, size);
        index.push_back(BlockIndexEntry{block_max_key, offset, size});
        block_buf.clear();
        block_max_key.clear();
    };

    for (const auto& rec : sorted_entries) {
        all_keys.push_back(rec.key);
        coding::append_u8(block_buf, rec.tombstone ? 1u : 0u);
        coding::append_u32(block_buf, static_cast<uint32_t>(rec.key.size()));
        coding::append_u32(block_buf, static_cast<uint32_t>(rec.value.size()));
        block_buf.append(rec.key);
        block_buf.append(rec.value);
        block_max_key = rec.key;
        if (block_buf.size() >= kTargetBlockBytes) {
            flush_block();
        }
    }
    flush_block();

    // Write sparse block index.
    const uint64_t index_offset = cursor;
    std::string index_buf;
    coding::append_u32(index_buf, static_cast<uint32_t>(index.size()));
    for (const auto& entry : index) {
        coding::append_u32(index_buf, static_cast<uint32_t>(entry.max_key.size()));
        index_buf.append(entry.max_key);
        coding::append_u64(index_buf, entry.offset);
        coding::append_u32(index_buf, entry.size);
    }
    uint32_t index_size = 0;
    write_block_payload(out, index_buf, cursor, index_size);

    // Write serialized Bloom filter block.
    const uint64_t bloom_offset = cursor;
    const BloomFilter bf = BloomFilter::build(all_keys, bloom_bits_per_key);
    uint32_t bloom_size = 0;
    write_block_payload(out, bf.encode(), cursor, bloom_size);

    // Write fixed-metadata footer: min_key, max_key, offsets, sizes, entry_count, magic, crc.
    std::string footer;
    const std::string& min_key = sorted_entries.front().key;
    const std::string& max_key = sorted_entries.back().key;
    coding::append_u64(footer, index_offset);
    coding::append_u32(footer, index_size);
    coding::append_u64(footer, bloom_offset);
    coding::append_u32(footer, bloom_size);
    coding::append_u64(footer, static_cast<uint64_t>(sorted_entries.size()));
    coding::append_u32(footer, static_cast<uint32_t>(min_key.size()));
    coding::append_u32(footer, static_cast<uint32_t>(max_key.size()));
    footer.append(min_key);
    footer.append(max_key);
    coding::append_u32(footer, coding::crc32(footer));
    coding::append_u32(footer, static_cast<uint32_t>(footer.size() + 4));
    coding::append_u64(footer, kMagic);

    out.write(footer.data(), static_cast<std::streamsize>(footer.size()));
    out.flush();
    out.close();

    // fsync temp file before atomic rename.
    const int fd = ::open(tmp_path.c_str(), O_RDONLY);
    if (fd >= 0) {
        ::fsync(fd);
        ::close(fd);
    }
    std::filesystem::rename(tmp_path, path);
}

SSTable::~SSTable() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

std::shared_ptr<SSTable> SSTable::open(std::filesystem::path path, uint64_t id, int level) {
    auto tbl = std::shared_ptr<SSTable>(new SSTable());
    tbl->path_ = std::move(path);
    tbl->id_ = id;
    tbl->level_ = level;
    tbl->file_size_ = std::filesystem::file_size(tbl->path_);
    if (tbl->file_size_ < 16) {
        throw std::runtime_error("Corrupted SSTable (too small): " + tbl->path_.string());
    }

    tbl->fd_ = ::open(tbl->path_.c_str(), O_RDONLY);
    if (tbl->fd_ < 0) {
        throw std::runtime_error("Failed to open SSTable: " + tbl->path_.string());
    }

    // Read trailing [footer_len:u32][magic:u64].
    char tail[12];
    pread_exact(tbl->fd_, tail, 12, tbl->file_size_ - 12);
    const uint32_t footer_len = coding::decode_u32(tail);
    const uint64_t magic = coding::decode_u64(tail + 4);
    if (magic != kMagic || footer_len < 40 || footer_len + 8 > tbl->file_size_) {
        throw std::runtime_error("Corrupted SSTable footer: " + tbl->path_.string());
    }

    std::string footer(footer_len, '\0');
    pread_exact(tbl->fd_, footer.data(), footer_len, tbl->file_size_ - 8 - footer_len);
    // Verify CRC over footer payload (excluding trailing crc32 + footer_len fields).
    const size_t body_len = footer_len - 8;
    const uint32_t expected_crc = coding::decode_u32(footer.data() + body_len);
    if (coding::crc32(footer.data(), body_len) != expected_crc) {
        throw std::runtime_error("SSTable footer CRC mismatch: " + tbl->path_.string());
    }

    const uint64_t index_offset = coding::decode_u64(footer.data() + 0);
    const uint32_t index_size = coding::decode_u32(footer.data() + 8);
    const uint64_t bloom_offset = coding::decode_u64(footer.data() + 12);
    const uint32_t bloom_size = coding::decode_u32(footer.data() + 20);
    tbl->entry_count_ = coding::decode_u64(footer.data() + 24);
    const uint32_t min_len = coding::decode_u32(footer.data() + 32);
    const uint32_t max_len = coding::decode_u32(footer.data() + 36);
    if (40ULL + min_len + max_len > body_len) {
        throw std::runtime_error("SSTable footer bounds invalid");
    }
    tbl->min_key_.assign(footer.data() + 40, min_len);
    tbl->max_key_.assign(footer.data() + 40 + min_len, max_len);

    // Load sparse block index into memory.
    std::string idx_frame(index_size, '\0');
    pread_exact(tbl->fd_, idx_frame.data(), index_size, index_offset);
    if (index_size < 8 || coding::crc32(idx_frame.data() + 4, index_size - 4) != coding::decode_u32(idx_frame.data())) {
        throw std::runtime_error("SSTable index CRC mismatch");
    }
    const char* p = idx_frame.data() + 4;
    const char* end = idx_frame.data() + index_size;
    const uint32_t num_blocks = coding::decode_u32(p);
    p += 4;
    tbl->index_.reserve(num_blocks);
    for (uint32_t i = 0; i < num_blocks; ++i) {
        if (p + 4 > end) throw std::runtime_error("SSTable index truncated");
        const uint32_t klen = coding::decode_u32(p);
        p += 4;
        if (p + klen + 12 > end) throw std::runtime_error("SSTable index entry truncated");
        BlockIndexEntry e;
        e.max_key.assign(p, klen);
        p += klen;
        e.offset = coding::decode_u64(p);
        p += 8;
        e.size = coding::decode_u32(p);
        p += 4;
        tbl->index_.push_back(std::move(e));
    }

    // Load Bloom filter block into memory.
    if (bloom_size >= 4) {
        std::string bf_frame(bloom_size, '\0');
        pread_exact(tbl->fd_, bf_frame.data(), bloom_size, bloom_offset);
        if (coding::crc32(bf_frame.data() + 4, bloom_size - 4) != coding::decode_u32(bf_frame.data())) {
            throw std::runtime_error("SSTable Bloom filter CRC mismatch");
        }
        BloomFilter::decode(std::string_view(bf_frame.data() + 4, bloom_size - 4), tbl->bloom_);
    }

    return tbl;
}

std::vector<SSTableRecord> SSTable::read_block(const BlockIndexEntry& idx) const {
    std::string frame(idx.size, '\0');
    pread_exact(fd_, frame.data(), idx.size, idx.offset);
    if (idx.size < 4 || coding::crc32(frame.data() + 4, idx.size - 4) != coding::decode_u32(frame.data())) {
        throw std::runtime_error("SSTable data block CRC mismatch: " + path_.string());
    }

    std::vector<SSTableRecord> out;
    const char* p = frame.data() + 4;
    const char* end = frame.data() + idx.size;
    while (p < end) {
        if (p + 9 > end) throw std::runtime_error("SSTable record header truncated");
        const bool tombstone = static_cast<uint8_t>(p[0]) != 0;
        const uint32_t klen = coding::decode_u32(p + 1);
        const uint32_t vlen = coding::decode_u32(p + 5);
        p += 9;
        if (p + klen + vlen > end) throw std::runtime_error("SSTable record payload truncated");
        SSTableRecord rec;
        rec.tombstone = tombstone;
        rec.key.assign(p, klen);
        p += klen;
        rec.value.assign(p, vlen);
        p += vlen;
        out.push_back(std::move(rec));
    }
    return out;
}

bool SSTable::get(std::string_view key, ValueEntry& out, bool use_bloom, ReadMetrics* metrics) const {
    if (key < min_key_ || key > max_key_) {
        return false;
    }
    if (use_bloom && !bloom_.empty()) {
        if (metrics) ++metrics->bloom_checked;
        if (!bloom_.may_contain(key)) {
            if (metrics) ++metrics->bloom_skipped;
            return false;
        }
    }

    // Binary search sparse index for first block whose max_key >= key.
    auto it = std::lower_bound(
        index_.begin(), index_.end(), key,
        [](const BlockIndexEntry& entry, std::string_view k) { return entry.max_key < k; });
    if (it == index_.end()) {
        return false;
    }

    if (metrics) ++metrics->blocks_read;
    const auto recs = read_block(*it);
    auto r = std::lower_bound(
        recs.begin(), recs.end(), key,
        [](const SSTableRecord& rec, std::string_view k) { return rec.key < k; });
    if (r != recs.end() && r->key == key) {
        out = ValueEntry{r->value, r->tombstone};
        return true;
    }
    return false;
}

std::vector<SSTableRecord> SSTable::read_all() const {
    std::vector<SSTableRecord> all;
    all.reserve(static_cast<size_t>(entry_count_));
    for (const auto& idx : index_) {
        auto blk = read_block(idx);
        all.insert(all.end(), std::make_move_iterator(blk.begin()), std::make_move_iterator(blk.end()));
    }
    return all;
}

std::vector<SSTableRecord> SSTable::scan(std::string_view start_key, std::string_view end_key) const {
    std::vector<SSTableRecord> out;
    if (!end_key.empty() && min_key_ >= end_key) return out;
    if (!start_key.empty() && max_key_ < start_key) return out;

    auto it = start_key.empty()
                  ? index_.begin()
                  : std::lower_bound(index_.begin(), index_.end(), start_key,
                                     [](const BlockIndexEntry& entry, std::string_view k) { return entry.max_key < k; });
    for (; it != index_.end(); ++it) {
        auto blk = read_block(*it);
        for (auto& rec : blk) {
            if (!start_key.empty() && rec.key < start_key) continue;
            if (!end_key.empty() && rec.key >= end_key) return out;
            out.push_back(std::move(rec));
        }
    }
    return out;
}

}  // namespace lsm
