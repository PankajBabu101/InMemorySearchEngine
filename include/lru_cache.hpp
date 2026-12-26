#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

namespace search {

// Thread-safe, O(1) sharded LRU cache with version-tagged lazy invalidation.
// - Set num_shards = 1 for strict global LRU eviction order.
// - Set num_shards > 1 (e.g., 16) to cut mutex contention across worker threads.
// - Never use std::shared_mutex here: get() calls std::list::splice(), which
//   mutates the doubly linked list on every cache hit.
template <typename Key, typename Value, typename Hash = std::hash<Key>>
class LRUCache {
public:
    using TermEpochs = std::vector<std::pair<std::size_t, std::uint64_t>>;

    struct Stats {
        std::uint64_t hits = 0;
        std::uint64_t misses = 0;
        std::uint64_t evictions = 0;
        std::uint64_t stale_evictions = 0;
        std::size_t size = 0;
        std::size_t capacity = 0;
        std::size_t shards = 0;

        double hit_rate() const noexcept {
            const std::uint64_t total = hits + misses;
            return total == 0 ? 0.0 : static_cast<double>(hits) / static_cast<double>(total);
        }
    };

    explicit LRUCache(std::size_t capacity, std::size_t num_shards = 16)
        : capacity_(capacity) {
        if (capacity_ == 0) {
            return;
        }
        const std::size_t actual_shards =
            std::max<std::size_t>(1, std::min(num_shards, capacity_));
        const std::size_t base_cap = capacity_ / actual_shards;
        const std::size_t remainder = capacity_ % actual_shards;

        shards_.reserve(actual_shards);
        for (std::size_t i = 0; i < actual_shards; ++i) {
            const std::size_t shard_cap = base_cap + (i < remainder ? 1 : 0);
            shards_.push_back(std::make_unique<Shard>(shard_cap));
        }
    }

    LRUCache(const LRUCache&) = delete;
    LRUCache& operator=(const LRUCache&) = delete;

    // Returns cached value if present and its version matches `current_version`.
    // On version mismatch, lazily purges the stale node in O(1) and returns nullopt.
    std::optional<Value> get(const Key& key, std::uint64_t current_version = 0) {
        return get_impl(key, [current_version](const Entry& e) noexcept {
            return e.version == current_version;
        });
    }

    // Returns cached value if present and `is_fresh(entry.epochs)` returns true.
    // On stale epoch mismatch, lazily purges the node in O(1) and increments stale_evictions.
    template <typename FreshPred>
    std::optional<Value> get_if_fresh(const Key& key, FreshPred&& is_fresh) {
        return get_impl(key, [&](const Entry& e) {
            return is_fresh(e.epochs);
        });
    }

    // Inserts or updates `key` with `value` and `version`, promoting it to MRU front.
    // Rejects strictly older writes when an existing entry holds a newer version.
    // Evicts the shard's LRU tail in O(1) if the shard is at capacity.
    void put(const Key& key, Value value, std::uint64_t version = 0) {
        put_impl(key, std::move(value), version, TermEpochs{}, [](const TermEpochs&) noexcept {
            return true;
        });
    }

    // Inserts or updates a term-epoch-tagged entry, opportunistically pruning stale LRU tail entries.
    template <typename FreshPred>
    void put_versioned(const Key& key,
                       Value value,
                       std::uint64_t version,
                       TermEpochs epochs,
                       FreshPred&& is_fresh) {
        put_impl(key, std::move(value), version, std::move(epochs),
                 std::forward<FreshPred>(is_fresh));
    }

    bool erase(const Key& key) {
        if (shards_.empty()) {
            return false;
        }
        Shard& shard = *shards_[shard_index(key)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        const auto map_it = shard.index.find(key);
        if (map_it == shard.index.end()) {
            return false;
        }
        shard.items.erase(map_it->second);
        shard.index.erase(map_it);
        return true;
    }

    // Clears one shard at a time (never acquires two shard mutexes simultaneously).
    void clear() {
        for (auto& shard_ptr : shards_) {
            std::lock_guard<std::mutex> lock(shard_ptr->mutex);
            shard_ptr->index.clear();
            shard_ptr->items.clear();
        }
    }

    std::size_t size() const {
        std::size_t total = 0;
        for (const auto& shard_ptr : shards_) {
            std::lock_guard<std::mutex> lock(shard_ptr->mutex);
            total += shard_ptr->items.size();
        }
        return total;
    }

    std::size_t capacity() const noexcept { return capacity_; }
    std::size_t shard_count() const noexcept { return shards_.size(); }

    Stats stats() const {
        Stats out;
        out.capacity = capacity_;
        out.shards = shards_.size();
        if (shards_.empty()) {
            out.misses = zero_cap_misses_.load(std::memory_order_relaxed);
            return out;
        }
        for (const auto& shard_ptr : shards_) {
            std::lock_guard<std::mutex> lock(shard_ptr->mutex);
            out.hits += shard_ptr->hits;
            out.misses += shard_ptr->misses;
            out.evictions += shard_ptr->evictions;
            out.stale_evictions += shard_ptr->stale_evictions;
            out.size += shard_ptr->items.size();
        }
        return out;
    }

    void reset_stats() {
        zero_cap_misses_.store(0, std::memory_order_relaxed);
        for (auto& shard_ptr : shards_) {
            std::lock_guard<std::mutex> lock(shard_ptr->mutex);
            shard_ptr->hits = 0;
            shard_ptr->misses = 0;
            shard_ptr->evictions = 0;
            shard_ptr->stale_evictions = 0;
        }
    }

private:
    struct Entry {
        Key key;
        Value value;
        std::uint64_t version = 0;
        TermEpochs epochs;
    };

    template <typename MatchFn>
    std::optional<Value> get_impl(const Key& key, MatchFn&& is_fresh) {
        if (shards_.empty()) {
            zero_cap_misses_.fetch_add(1, std::memory_order_relaxed);
            return std::nullopt;
        }

        Shard& shard = *shards_[shard_index(key)];
        std::lock_guard<std::mutex> lock(shard.mutex);

        const auto map_it = shard.index.find(key);
        if (map_it == shard.index.end()) {
            ++shard.misses;
            return std::nullopt;
        }

        if (!is_fresh(*map_it->second)) {
            shard.items.erase(map_it->second);
            shard.index.erase(map_it);
            ++shard.stale_evictions;
            ++shard.misses;
            return std::nullopt;
        }

        shard.items.splice(shard.items.begin(), shard.items, map_it->second);
        ++shard.hits;
        return map_it->second->value;
    }

    template <typename FreshPred>
    void put_impl(const Key& key,
                  Value value,
                  std::uint64_t version,
                  TermEpochs epochs,
                  FreshPred&& is_fresh) {
        if (shards_.empty()) {
            return;
        }

        Shard& shard = *shards_[shard_index(key)];
        std::lock_guard<std::mutex> lock(shard.mutex);

        const auto map_it = shard.index.find(key);
        if (map_it != shard.index.end()) {
            if (map_it->second->version > version) {
                return;
            }
            map_it->second->value = std::move(value);
            map_it->second->version = version;
            map_it->second->epochs = std::move(epochs);
            shard.items.splice(shard.items.begin(), shard.items, map_it->second);
            return;
        }

        constexpr std::size_t kPruneBudget = 4;
        for (std::size_t checks = 0; checks < kPruneBudget && !shard.items.empty(); ++checks) {
            const Entry& tail = shard.items.back();
            if (tail.epochs.empty() || is_fresh(tail.epochs)) {
                break;
            }
            shard.index.erase(tail.key);
            shard.items.pop_back();
            ++shard.stale_evictions;
        }

        if (shard.items.size() >= shard.capacity) {
            const Key& victim_key = shard.items.back().key;
            shard.index.erase(victim_key);
            shard.items.pop_back();
            ++shard.evictions;
        }

        shard.items.emplace_front(Entry{key, std::move(value), version, std::move(epochs)});
        try {
            shard.index.emplace(shard.items.front().key, shard.items.begin());
        } catch (...) {
            shard.items.pop_front();
            throw;
        }
    }

    using ListType = std::list<Entry>;
    using ListIter = typename ListType::iterator;

    // Cache-line isolated shard state: stats sit under shard.mutex to avoid shared atomic bouncing.
    struct alignas(64) Shard {
        explicit Shard(std::size_t cap) : capacity(cap) {
            index.reserve(cap > 0 ? cap : 1);
        }

        const std::size_t capacity;
        mutable std::mutex mutex;
        ListType items;
        std::unordered_map<Key, ListIter, Hash> index;
        std::uint64_t hits = 0;
        std::uint64_t misses = 0;
        std::uint64_t evictions = 0;
        std::uint64_t stale_evictions = 0;
    };

    // SplitMix64 finalizer decouples shard selection from unordered_map's
    // internal bucket modulus so keys spread evenly within each shard.
    std::size_t shard_index(const Key& key) const noexcept {
        if (shards_.size() == 1) {
            return 0;
        }
        std::uint64_t h = static_cast<std::uint64_t>(hasher_(key));
        h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9ULL;
        h = (h ^ (h >> 27)) * 0x94d049bb133111ebULL;
        h = h ^ (h >> 31);
        return static_cast<std::size_t>(h % shards_.size());
    }

    const std::size_t capacity_;
    Hash hasher_{};
    std::vector<std::unique_ptr<Shard>> shards_;

    std::atomic<std::uint64_t> zero_cap_misses_{0};
};

}  // namespace search