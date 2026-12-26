#pragma once

#include <cmath>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "lsm/coding.hpp"

namespace lsm {

// Compact Bloom filter using double hashing (Kirsch-Mitzenmacher optimization).
// Default 10 bits/key yields ~0.8% false-positive rate with k = 7 hash probes.
class BloomFilter {
public:
    BloomFilter() = default;

    static BloomFilter build(const std::vector<std::string>& keys, uint32_t bits_per_key = 10) {
        BloomFilter bf;
        if (keys.empty() || bits_per_key == 0) {
            return bf;
        }
        const size_t min_bits = 64;
        size_t bits = std::max(min_bits, keys.size() * static_cast<size_t>(bits_per_key));
        const size_t bytes = (bits + 7) / 8;
        bits = bytes * 8;

        bf.bits_.assign(bytes, 0);
        uint32_t k = static_cast<uint32_t>(std::lround(static_cast<double>(bits_per_key) * 0.693147));
        if (k < 1) k = 1;
        if (k > 30) k = 30;
        bf.k_ = k;

        for (const auto& key : keys) {
            uint64_t h1 = fnv1a_64(key);
            uint64_t h2 = splitmix64(h1 ^ 0x9E3779B97F4A7C15ULL);
            if (h2 == 0) h2 = 0x27D4EB2F165667C5ULL;
            for (uint32_t i = 0; i < bf.k_; ++i) {
                const uint64_t idx = (h1 + i * h2) % bits;
                bf.bits_[idx / 8] |= static_cast<char>(1u << (idx % 8));
            }
        }
        return bf;
    }

    bool may_contain(std::string_view key) const {
        if (bits_.empty()) {
            return true;  // Disabled/empty filter conservatively falls through to disk.
        }
        const size_t bits = bits_.size() * 8;
        uint64_t h1 = fnv1a_64(key);
        uint64_t h2 = splitmix64(h1 ^ 0x9E3779B97F4A7C15ULL);
        if (h2 == 0) h2 = 0x27D4EB2F165667C5ULL;
        for (uint32_t i = 0; i < k_; ++i) {
            const uint64_t idx = (h1 + i * h2) % bits;
            if ((static_cast<uint8_t>(bits_[idx / 8]) & (1u << (idx % 8))) == 0) {
                return false;
            }
        }
        return true;
    }

    bool empty() const { return bits_.empty(); }
    size_t byte_size() const { return bits_.size(); }
    uint32_t hash_count() const { return k_; }

    std::string encode() const {
        std::string out;
        out.reserve(8 + bits_.size());
        coding::append_u32(out, k_);
        coding::append_u32(out, static_cast<uint32_t>(bits_.size()));
        out.append(bits_);
        return out;
    }

    static bool decode(std::string_view raw, BloomFilter& out) {
        if (raw.size() < 8) return false;
        const uint32_t k = coding::decode_u32(raw.data());
        const uint32_t len = coding::decode_u32(raw.data() + 4);
        if (raw.size() < 8 + static_cast<size_t>(len)) return false;
        out.k_ = k;
        out.bits_.assign(raw.data() + 8, len);
        return true;
    }

private:
    static uint64_t fnv1a_64(std::string_view s) {
        uint64_t h = 14695981039346656037ULL;
        for (unsigned char c : s) {
            h ^= c;
            h *= 1099511628211ULL;
        }
        return h;
    }

    static uint64_t splitmix64(uint64_t x) {
        x += 0x9E3779B97F4A7C15ULL;
        x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
        x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
        return x ^ (x >> 31);
    }

    uint32_t k_ = 0;
    std::string bits_;
};

}  // namespace lsm
