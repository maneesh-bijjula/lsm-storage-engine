#pragma once

#include <array>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace lsm::coding {

inline void append_u8(std::string& dst, uint8_t v) {
    dst.push_back(static_cast<char>(v));
}

inline void append_u32(std::string& dst, uint32_t v) {
    char buf[4];
    buf[0] = static_cast<char>(v & 0xFFu);
    buf[1] = static_cast<char>((v >> 8) & 0xFFu);
    buf[2] = static_cast<char>((v >> 16) & 0xFFu);
    buf[3] = static_cast<char>((v >> 24) & 0xFFu);
    dst.append(buf, 4);
}

inline void append_u64(std::string& dst, uint64_t v) {
    char buf[8];
    for (int i = 0; i < 8; ++i) {
        buf[i] = static_cast<char>((v >> (8 * i)) & 0xFFu);
    }
    dst.append(buf, 8);
}

inline uint32_t decode_u32(const char* p) {
    return static_cast<uint32_t>(static_cast<uint8_t>(p[0])) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[1])) << 8) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[2])) << 16) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[3])) << 24);
}

inline uint64_t decode_u64(const char* p) {
    uint64_t out = 0;
    for (int i = 0; i < 8; ++i) {
        out |= static_cast<uint64_t>(static_cast<uint8_t>(p[i])) << (8 * i);
    }
    return out;
}

inline uint32_t crc32(const char* data, size_t len) {
    static const std::array<uint32_t, 256> table = [] {
        std::array<uint32_t, 256> t{};
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k) {
                c = (c & 1u) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
            }
            t[i] = c;
        }
        return t;
    }();

    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i) {
        const auto byte = static_cast<uint8_t>(data[i]);
        crc = table[(crc ^ byte) & 0xFFu] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFFu;
}

inline uint32_t crc32(std::string_view sv) {
    return crc32(sv.data(), sv.size());
}

}  // namespace lsm::coding
