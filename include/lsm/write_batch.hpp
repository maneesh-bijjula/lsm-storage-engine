#pragma once

#include <string>
#include <string_view>
#include <vector>

namespace lsm {

struct BatchEntry {
    bool is_delete = false;
    std::string key;
    std::string value;
};

// Atomic multi-key mutation group written as a single CRC32-protected WAL record.
// Either all operations in the batch survive crash recovery or none do.
class WriteBatch {
public:
    void put(std::string_view key, std::string_view value) {
        entries_.push_back(BatchEntry{false, std::string(key), std::string(value)});
    }

    void del(std::string_view key) {
        entries_.push_back(BatchEntry{true, std::string(key), {}});
    }

    void clear() { entries_.clear(); }
    bool empty() const { return entries_.empty(); }
    size_t size() const { return entries_.size(); }
    const std::vector<BatchEntry>& entries() const { return entries_; }

private:
    std::vector<BatchEntry> entries_;
};

}  // namespace lsm
