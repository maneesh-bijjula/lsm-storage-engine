#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace lsm {

struct ValueEntry {
    std::string value;
    bool tombstone = false;
};

// Probabilistic ordered SkipList backing the mutable MemTable.
// Supports O(log N) inserts/updates/lookups, tombstone deletes, and ordered scans.
class SkipList {
public:
    static constexpr int kMaxHeight = 12;

    struct Node {
        std::string key;
        std::string value;
        bool tombstone = false;
        std::array<Node*, kMaxHeight> next{};
    };

    SkipList() : head_(std::make_unique<Node>()), rng_(0xC0FFEE123456789BULL) {}
    ~SkipList() { clear(); }

    SkipList(const SkipList&) = delete;
    SkipList& operator=(const SkipList&) = delete;

    void put(std::string_view key, std::string_view value, bool tombstone = false) {
        std::array<Node*, kMaxHeight> prev{};
        Node* x = head_.get();
        for (int i = height_ - 1; i >= 0; --i) {
            while (x->next[i] != nullptr && x->next[i]->key < key) {
                x = x->next[i];
            }
            prev[i] = x;
        }
        x = x->next[0];
        if (x != nullptr && x->key == key) {
            approx_bytes_ -= x->value.size();
            x->value.assign(value);
            x->tombstone = tombstone;
            approx_bytes_ += x->value.size();
            return;
        }

        const int h = random_height();
        if (h > height_) {
            for (int i = height_; i < h; ++i) {
                prev[i] = head_.get();
            }
            height_ = h;
        }

        auto* node = new Node();
        node->key.assign(key);
        node->value.assign(value);
        node->tombstone = tombstone;
        for (int i = 0; i < h; ++i) {
            node->next[i] = prev[i]->next[i];
            prev[i]->next[i] = node;
        }
        ++count_;
        approx_bytes_ += sizeof(Node) + node->key.size() + node->value.size();
    }

    std::optional<ValueEntry> get(std::string_view key) const {
        const Node* x = head_.get();
        for (int i = height_ - 1; i >= 0; --i) {
            while (x->next[i] != nullptr && x->next[i]->key < key) {
                x = x->next[i];
            }
        }
        x = x->next[0];
        if (x != nullptr && x->key == key) {
            return ValueEntry{x->value, x->tombstone};
        }
        return std::nullopt;
    }

    struct SnapshotEntry {
        std::string key;
        std::string value;
        bool tombstone = false;
    };

    std::vector<SnapshotEntry> entries() const {
        std::vector<SnapshotEntry> out;
        out.reserve(count_);
        for (const Node* x = head_->next[0]; x != nullptr; x = x->next[0]) {
            out.push_back(SnapshotEntry{x->key, x->value, x->tombstone});
        }
        return out;
    }

    void clear() {
        Node* x = head_->next[0];
        while (x != nullptr) {
            Node* nxt = x->next[0];
            delete x;
            x = nxt;
        }
        head_->next.fill(nullptr);
        height_ = 1;
        count_ = 0;
        approx_bytes_ = 0;
    }

    size_t size() const { return count_; }
    bool empty() const { return count_ == 0; }
    size_t approx_bytes() const { return approx_bytes_; }

private:
    int random_height() {
        int h = 1;
        while (h < kMaxHeight && (rng_() & 3u) == 0u) {
            ++h;
        }
        return h;
    }

    std::unique_ptr<Node> head_;
    int height_ = 1;
    size_t count_ = 0;
    size_t approx_bytes_ = 0;
    std::mt19937_64 rng_;
};

}  // namespace lsm
