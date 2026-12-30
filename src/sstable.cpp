#include "lsm/sstable.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <fstream>
#include <memory>
#include <stdexcept>

#include "lsm/coding.hpp"
#include "lsm/wal.hpp"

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

size_t common_prefix_len(std::string_view a, std::string_view b) {
    const size_t n = std::min(a.size(), b.size());
    size_t i = 0;
    while (i < n && a[i] == b[i]) {
        ++i;
    }
    return i;
}

size_t estimate_records_bytes(const std::vector<SSTableRecord>& recs) {
    size_t bytes = sizeof(std::vector<SSTableRecord>);
    for (const auto& r : recs) {
        bytes += sizeof(SSTableRecord) + r.key.size() + r.value.size();
    }
    return bytes;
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
    std::vector<std::string> unique_keys;
    unique_keys.reserve(sorted_entries.size());

    std::string block_buf;
    std::string prev_key;
    std::string block_max_key;
    uint64_t cursor = 0;

    auto flush_block = [&] {
        if (block_buf.empty()) return;
        const uint64_t offset = cursor;
        uint32_t size = 0;
        write_block_payload(out, block_buf, cursor, size);
        index.push_back(BlockIndexEntry{block_max_key, offset, size});
        block_buf.clear();
        prev_key.clear();
        block_max_key.clear();
    };

    for (const auto& rec : sorted_entries) {
        if (unique_keys.empty() || unique_keys.back() != rec.key) {
            unique_keys.push_back(rec.key);
        }
        const size_t shared = prev_key.empty() ? 0 : common_prefix_len(prev_key, rec.key);
        const size_t unshared = rec.key.size() - shared;

        // Prefix-compressed record: [shared:u32][unshared:u32][vlen:u32][tomb:u8][seq:u64][unshared_key][val]
        coding::append_u32(block_buf, static_cast<uint32_t>(shared));
        coding::append_u32(block_buf, static_cast<uint32_t>(unshared));
        coding::append_u32(block_buf, static_cast<uint32_t>(rec.value.size()));
        coding::append_u8(block_buf, rec.tombstone ? 1u : 0u);
        coding::append_u64(block_buf, rec.seq);
        block_buf.append(rec.key.data() + shared, unshared);
        block_buf.append(rec.value);

        prev_key = rec.key;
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

    // Write serialized Bloom filter over unique keys.
    const uint64_t bloom_offset = cursor;
    const BloomFilter bf = BloomFilter::build(unique_keys, bloom_bits_per_key);
    uint32_t bloom_size = 0;
    write_block_payload(out, bf.encode(), cursor, bloom_size);

    // Footer: [index_off:u64][index_sz:u32][bloom_off:u64][bloom_sz:u32][entries:u64][min_len:u32][max_len:u32][min][max][crc:u32][footer_len:u32][magic:u64]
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
    if (!out) {
        out.close();
        std::filesystem::remove(tmp_path);
        throw std::runtime_error("SSTable flush failed: " + tmp_path.string());
    }
    out.close();

    // POSIX crash durability: fsync temp file, atomic rename, then fsync parent directory.
    const int fd = ::open(tmp_path.c_str(), O_RDONLY);
    if (fd >= 0) {
        if (::fsync(fd) != 0) {
            ::close(fd);
            std::filesystem::remove(tmp_path);
            throw std::runtime_error("SSTable fsync failed: " + tmp_path.string());
        }
        ::close(fd);
    }
    std::filesystem::rename(tmp_path, path);
    WriteAheadLog::fsync_directory(path.parent_path());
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
    if (tbl->file_size_ < 20) {
        throw std::runtime_error("Corrupted SSTable (too small): " + tbl->path_.string());
    }

    tbl->fd_ = ::open(tbl->path_.c_str(), O_RDONLY);
    if (tbl->fd_ < 0) {
        throw std::runtime_error("Failed to open SSTable: " + tbl->path_.string());
    }

    char tail[12];
    pread_exact(tbl->fd_, tail, 12, tbl->file_size_ - 12);
    const uint32_t footer_len = coding::decode_u32(tail);
    const uint64_t magic = coding::decode_u64(tail + 4);
    if (magic != kMagic || footer_len < 48 || static_cast<uint64_t>(footer_len) + 8 > tbl->file_size_) {
        throw std::runtime_error("Corrupted SSTable footer: " + tbl->path_.string());
    }

    std::string footer(footer_len, '\0');
    const uint64_t footer_start = tbl->file_size_ - 8 - footer_len;
    pread_exact(tbl->fd_, footer.data(), footer_len, footer_start);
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
    if (index_size < 8 || index_offset > footer_start || static_cast<uint64_t>(index_size) > footer_start - index_offset) {
        throw std::runtime_error("SSTable index bounds invalid");
    }
    if (bloom_size > 0 && (bloom_size < 4 || bloom_offset > footer_start || static_cast<uint64_t>(bloom_size) > footer_start - bloom_offset)) {
        throw std::runtime_error("SSTable Bloom filter bounds invalid");
    }
    tbl->min_key_.assign(footer.data() + 40, min_len);
    tbl->max_key_.assign(footer.data() + 40 + min_len, max_len);

    // Load and validate sparse block index.
    std::string idx_frame(index_size, '\0');
    pread_exact(tbl->fd_, idx_frame.data(), index_size, index_offset);
    if (coding::crc32(idx_frame.data() + 4, index_size - 4) != coding::decode_u32(idx_frame.data())) {
        throw std::runtime_error("SSTable index CRC mismatch");
    }
    const char* p = idx_frame.data() + 4;
    const char* end = idx_frame.data() + index_size;
    const uint32_t num_blocks = coding::decode_u32(p);
    p += 4;
    // Each index entry requires at least 16 bytes (klen + offset + size).
    if (static_cast<uint64_t>(num_blocks) > static_cast<uint64_t>(end - p) / 16ULL) {
        throw std::runtime_error("SSTable index block count exceeds payload");
    }
    tbl->index_.reserve(num_blocks);
    for (uint32_t i = 0; i < num_blocks; ++i) {
        if (static_cast<size_t>(end - p) < 4) throw std::runtime_error("SSTable index truncated");
        const uint32_t klen = coding::decode_u32(p);
        p += 4;
        if (static_cast<size_t>(end - p) < static_cast<size_t>(klen) + 12) {
            throw std::runtime_error("SSTable index entry truncated");
        }
        BlockIndexEntry e;
        e.max_key.assign(p, klen);
        p += klen;
        e.offset = coding::decode_u64(p);
        p += 8;
        e.size = coding::decode_u32(p);
        p += 4;
        if (e.size < 4 || e.offset > index_offset || static_cast<uint64_t>(e.size) > index_offset - e.offset) {
            throw std::runtime_error("SSTable data block bounds invalid");
        }
        tbl->index_.push_back(std::move(e));
    }

    // Load Bloom filter block.
    if (bloom_size >= 4) {
        std::string bf_frame(bloom_size, '\0');
        pread_exact(tbl->fd_, bf_frame.data(), bloom_size, bloom_offset);
        if (coding::crc32(bf_frame.data() + 4, bloom_size - 4) != coding::decode_u32(bf_frame.data())) {
            throw std::runtime_error("SSTable Bloom filter CRC mismatch");
        }
        if (!BloomFilter::decode(std::string_view(bf_frame.data() + 4, bloom_size - 4), tbl->bloom_)) {
            throw std::runtime_error("SSTable Bloom filter payload invalid");
        }
    }

    return tbl;
}

std::shared_ptr<const std::vector<SSTableRecord>> SSTable::read_block(
    const BlockIndexEntry& idx,
    BlockCacheType* block_cache,
    ReadMetrics* metrics) const {
    if (block_cache != nullptr) {
        if (auto cached = block_cache->get(id_, idx.offset); cached != nullptr) {
            if (metrics) ++metrics->block_cache_hits;
            return cached;
        }
    }

    if (metrics) ++metrics->blocks_read;
    std::string frame(idx.size, '\0');
    pread_exact(fd_, frame.data(), idx.size, idx.offset);
    if (idx.size < 4 || coding::crc32(frame.data() + 4, idx.size - 4) != coding::decode_u32(frame.data())) {
        throw std::runtime_error("SSTable data block CRC mismatch: " + path_.string());
    }

    auto out = std::make_shared<std::vector<SSTableRecord>>();
    const char* p = frame.data() + 4;
    const char* end = frame.data() + idx.size;
    std::string prev_key;
    while (p < end) {
        if (static_cast<size_t>(end - p) < 21) throw std::runtime_error("SSTable record header truncated");
        const uint32_t shared = coding::decode_u32(p);
        const uint32_t unshared = coding::decode_u32(p + 4);
        const uint32_t vlen = coding::decode_u32(p + 8);
        const bool tombstone = static_cast<uint8_t>(p[12]) != 0;
        const uint64_t seq = coding::decode_u64(p + 13);
        p += 21;
        if (shared > prev_key.size() || static_cast<size_t>(end - p) < static_cast<size_t>(unshared) + static_cast<size_t>(vlen)) {
            throw std::runtime_error("SSTable record payload corrupted");
        }
        SSTableRecord rec;
        rec.key.reserve(shared + unshared);
        rec.key.append(prev_key.data(), shared);
        rec.key.append(p, unshared);
        p += unshared;
        rec.value.assign(p, vlen);
        p += vlen;
        rec.seq = seq;
        rec.tombstone = tombstone;
        prev_key = rec.key;
        out->push_back(std::move(rec));
    }

    if (block_cache != nullptr) {
        block_cache->put(id_, idx.offset, out, estimate_records_bytes(*out));
    }
    return out;
}

bool SSTable::get(
    std::string_view key,
    uint64_t read_seq,
    ValueEntry& out,
    bool use_bloom,
    BlockCacheType* block_cache,
    ReadMetrics* metrics) const {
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

    auto it = std::lower_bound(
        index_.begin(), index_.end(), key,
        [](const BlockIndexEntry& entry, std::string_view k) { return entry.max_key < k; });

    // A key with multiple MVCC versions can span across a block boundary when older
    // versions sit at the start of the next block.
    for (; it != index_.end(); ++it) {
        if (it != index_.begin() && std::prev(it)->max_key > key) {
            break;
        }
        const auto recs = read_block(*it, block_cache, metrics);
        auto r = std::lower_bound(
            recs->begin(), recs->end(), key,
            [](const SSTableRecord& rec, std::string_view k) { return rec.key < k; });
        while (r != recs->end() && r->key == key) {
            if (r->seq <= read_seq) {
                out = ValueEntry{r->value, r->tombstone, r->seq};
                return true;
            }
            ++r;
        }
        if (it->max_key > key) {
            break;
        }
    }
    return false;
}

std::vector<SSTableRecord> SSTable::read_all() const {
    std::vector<SSTableRecord> all;
    all.reserve(static_cast<size_t>(entry_count_));
    for (const auto& idx : index_) {
        const auto blk = read_block(idx, nullptr, nullptr);
        all.insert(all.end(), blk->begin(), blk->end());
    }
    return all;
}

std::vector<SSTableRecord> SSTable::scan(std::string_view start_key, std::string_view end_key, BlockCacheType* block_cache) const {
    std::vector<SSTableRecord> out;
    if (!end_key.empty() && min_key_ >= end_key) return out;
    if (!start_key.empty() && max_key_ < start_key) return out;

    auto it = start_key.empty()
                  ? index_.begin()
                  : std::lower_bound(index_.begin(), index_.end(), start_key,
                                     [](const BlockIndexEntry& entry, std::string_view k) { return entry.max_key < k; });
    for (; it != index_.end(); ++it) {
        const auto blk = read_block(*it, block_cache, nullptr);
        for (const auto& rec : *blk) {
            if (!start_key.empty() && rec.key < start_key) continue;
            if (!end_key.empty() && rec.key >= end_key) return out;
            out.push_back(rec);
        }
    }
    return out;
}

size_t SSTable::find_block_for(std::string_view start_key) const {
    if (start_key.empty()) return 0;
    auto it = std::lower_bound(
        index_.begin(), index_.end(), start_key,
        [](const BlockIndexEntry& entry, std::string_view k) { return entry.max_key < k; });
    return static_cast<size_t>(it - index_.begin());
}

std::shared_ptr<const std::vector<SSTableRecord>> SSTable::read_block_at(size_t block_idx, BlockCacheType* block_cache) const {
    if (block_idx >= index_.size()) {
        return nullptr;
    }
    return read_block(index_[block_idx], block_cache, nullptr);
}

}  // namespace lsm
