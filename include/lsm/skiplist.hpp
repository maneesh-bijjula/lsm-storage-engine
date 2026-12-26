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
    uint64_t seq = 0;
};

// MVCC-aware probabilistic ordered SkipList backing the mutable MemTable.
// Entries are ordered by (key ASC, seq DESC) so point reads for any snapshot
// simply find the first node matching key with node.seq <= read_seq.
class SkipList {
public:
    static constexpr int kMaxHeight = 12;

    struct Node {
        std::string key;
        std::string value;
        uint64_t seq = 0;
        bool tombstone = false;
        std::array<Node*, kMaxHeight> next{};
    };

    SkipList() : head_(std::make_unique<Node>()), rng_(0xC0FFEE123456789BULL) {}
    ~SkipList() { clear(); }

    SkipList(const SkipList&) = delete;
    SkipList& operator=(const SkipList&) = delete;

    void put(std::string_view key, std::string_view value, uint64_t seq, bool tombstone = false) {
        std::array<Node*, kMaxHeight> prev{};
        Node* x = head_.get();
        for (int i = height_ - 1; i >= 0; --i) {
            while (x->next[i] != nullptr && comes_before(x->next[i]->key, x->next[i]->seq, key, seq)) {
                x = x->next[i];
            }
            prev[i] = x;
        }
        x = x->next[0];
        if (x != nullptr && x->key == key && x->seq == seq) {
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
        node->seq = seq;
        node->tombstone = tombstone;
        for (int i = 0; i < h; ++i) {
            node->next[i] = prev[i]->next[i];
            prev[i]->next[i] = node;
        }
        ++count_;
        approx_bytes_ += sizeof(Node) + node->key.size() + node->value.size();
    }

    // Returns the newest version of key with seq <= read_seq.
    std::optional<ValueEntry> get(std::string_view key, uint64_t read_seq) const {
        const Node* x = head_.get();
        for (int i = height_ - 1; i >= 0; --i) {
            while (x->next[i] != nullptr && comes_before(x->next[i]->key, x->next[i]->seq, key, read_seq)) {
                x = x->next[i];
            }
        }
        x = x->next[0];
        while (x != nullptr && x->key == key) {
            if (x->seq <= read_seq) {
                return ValueEntry{x->value, x->tombstone, x->seq};
            }
            x = x->next[0];
        }
        return std::nullopt;
    }

    struct SnapshotEntry {
        std::string key;
        std::string value;
        uint64_t seq = 0;
        bool tombstone = false;
    };

    std::vector<SnapshotEntry> entries() const {
        std::vector<SnapshotEntry> out;
        out.reserve(count_);
        for (const Node* x = head_->next[0]; x != nullptr; x = x->next[0]) {
            out.push_back(SnapshotEntry{x->key, x->value, x->seq, x->tombstone});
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
    static bool comes_before(std::string_view a_key, uint64_t a_seq, std::string_view b_key, uint64_t b_seq) {
        if (a_key != b_key) return a_key < b_key;
        return a_seq > b_seq;  // Newer sequence numbers come first.
    }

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
