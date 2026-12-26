#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "lru_cache.hpp"

#define REQUIRE(cond)                                                              \
    do {                                                                           \
        if (!(cond)) {                                                             \
            std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " \
                      << #cond << "\n";                                            \
            std::abort();                                                          \
        }                                                                          \
    } while (false)

namespace {

std::string make_key(const char* prefix, int n) {
    std::string s(prefix);
    s += std::to_string(n);
    return s;
}

void test_capacity_zero() {
    search::LRUCache<std::string, int> cache(0, 4);
    cache.put("a", 1, 1);
    REQUIRE(!cache.get("a", 1).has_value());
    REQUIRE(!cache.erase("a"));
    REQUIRE(cache.size() == 0);
    REQUIRE(cache.capacity() == 0);
    REQUIRE(cache.shard_count() == 0);
    const auto st = cache.stats();
    REQUIRE(st.hits == 0 && st.misses == 1 && st.evictions == 0);
    REQUIRE(std::abs(st.hit_rate() - 0.0) < 1e-12);
    cache.clear();
    std::cout << "[PASS] test_capacity_zero\n";
}

void test_exact_lru_eviction() {
    // 1 shard guarantees strict global LRU ordering.
    search::LRUCache<std::string, int> cache(3, 1);
    cache.put("a", 1);  // [a]
    cache.put("b", 2);  // [b, a]
    cache.put("c", 3);  // [c, b, a]
    REQUIRE(cache.size() == 3);

    // Accessing "a" promotes it to MRU: [a, c, b]
    auto val_a = cache.get("a");
    REQUIRE(val_a.has_value() && *val_a == 1);

    // Inserting "d" must evict LRU tail "b": [d, a, c]
    cache.put("d", 4);
    REQUIRE(!cache.get("b").has_value());
    REQUIRE(cache.get("a").value() == 1);  // [a, d, c]
    REQUIRE(cache.get("c").value() == 3);  // [c, a, d]

    // Updating existing key "d" refreshes it without evicting: [d, c, a]
    cache.put("d", 40);
    REQUIRE(cache.size() == 3);

    // Inserting "e" must evict LRU tail "a": [e, d, c]
    cache.put("e", 5);
    REQUIRE(!cache.get("a").has_value());
    REQUIRE(cache.get("d").value() == 40);
    REQUIRE(cache.get("c").value() == 3);
    REQUIRE(cache.get("e").value() == 5);

    const auto st = cache.stats();
    REQUIRE(st.evictions == 2);
    REQUIRE(st.hits == 6);
    REQUIRE(st.misses == 2);
    REQUIRE(std::abs(st.hit_rate() - 0.75) < 1e-12);
    std::cout << "[PASS] test_exact_lru_eviction\n";
}

void test_version_invalidation() {
    search::LRUCache<std::string, std::vector<std::uint64_t>> cache(4, 1);
    cache.put("distributed key", {2, 1}, 10);

    // Matching version hits.
    auto hit = cache.get("distributed key", 10);
    REQUIRE(hit.has_value() && hit->size() == 2 && (*hit)[0] == 2);

    // Index moved to version 11 -> stale entry purged lazily.
    auto stale = cache.get("distributed key", 11);
    REQUIRE(!stale.has_value());
    REQUIRE(cache.size() == 0);

    // Even reading with old version 10 now misses because entry was erased.
    REQUIRE(!cache.get("distributed key", 10).has_value());

    // Re-populating at version 11 hits again.
    cache.put("distributed key", {4, 2, 1}, 11);
    auto fresh = cache.get("distributed key", 11);
    REQUIRE(fresh.has_value() && fresh->size() == 3 && (*fresh)[0] == 4);

    // Explicit erase works.
    REQUIRE(cache.erase("distributed key"));
    REQUIRE(!cache.erase("distributed key"));
    REQUIRE(cache.size() == 0);

    const auto st = cache.stats();
    REQUIRE(st.hits == 2 && st.misses == 2 && st.stale_evictions == 1);
    std::cout << "[PASS] test_version_invalidation\n";
}

void test_put_monotonic_version_guard() {
    // 1 shard ensures deterministic LRU ordering alongside version checks.
    search::LRUCache<std::string, int> cache(2, 1);

    cache.put("a", 10, 1);
    cache.put("b", 200, 5);

    // Slow worker holding older version 2 must not overwrite cached version 5 or promote "b".
    cache.put("b", 99, 2);
    REQUIRE(cache.get("b", 5).value() == 200);
    REQUIRE(!cache.get("b", 2).has_value());  // Re-check misses & purges if stale; restore V5 below.

    cache.put("b", 200, 5);
    // Access "a" so "a" is MRU and "b" is LRU, then try stale overwrite on "b".
    REQUIRE(cache.get("a", 1).value() == 10);
    cache.put("b", 99, 2);
    // Rejected put must NOT promote "b" over "a"; inserting "c" still evicts "b".
    cache.put("c", 30, 1);
    REQUIRE(!cache.get("b", 5).has_value());
    REQUIRE(cache.get("a", 1).value() == 10);
    REQUIRE(cache.get("c", 1).value() == 30);

    // Equal and strictly newer versions update normally.
    cache.put("c", 31, 1);
    REQUIRE(cache.get("c", 1).value() == 31);
    cache.put("c", 32, 2);
    REQUIRE(cache.get("c", 2).value() == 32);

    std::cout << "[PASS] test_put_monotonic_version_guard\n";
}

void test_term_epoch_opportunistic_pruning() {
    search::LRUCache<std::string, int> cache(2, 1);
    std::array<std::uint64_t, 4> epochs{{1, 1, 1, 1}};
    auto is_fresh = [&](const search::LRUCache<std::string, int>::TermEpochs& sig) {
        for (const auto& [b, expected] : sig) {
            if (epochs[b] != expected) {
                return false;
            }
        }
        return true;
    };

    cache.put_versioned("q0", 10, 1, {{0, 1}}, is_fresh);
    cache.put_versioned("q1", 20, 2, {{1, 1}}, is_fresh);
    REQUIRE(cache.get_if_fresh("q0", is_fresh).value() == 10);  // LRU order: [q0, q1]

    // Invalidate term 1 (q1 stays dead at LRU tail) while q0 remains live.
    epochs[1] = 2;
    // Inserting q2 opportunistically prunes dead stale tail q1 instead of counting a live eviction.
    cache.put_versioned("q2", 30, 3, {{2, 1}}, is_fresh);

    REQUIRE(cache.get_if_fresh("q0", is_fresh).value() == 10);
    REQUIRE(cache.get_if_fresh("q2", is_fresh).value() == 30);
    REQUIRE(!cache.get_if_fresh("q1", is_fresh).has_value());

    const auto st = cache.stats();
    REQUIRE(st.evictions == 0);
    REQUIRE(st.stale_evictions == 1);
    REQUIRE(st.size == 2);
    std::cout << "[PASS] test_term_epoch_opportunistic_pruning\n";
}

void test_sharded_capacity_and_clear() {
    // Odd capacity across 16 shards exercises remainder distribution (100 = 4*7 + 12*6).
    search::LRUCache<std::string, int> cache(100, 16);
    REQUIRE(cache.shard_count() == 16);
    REQUIRE(cache.capacity() == 100);

    // Insert 1000 distinct keys so every shard fills past its capacity.
    constexpr std::size_t kTotalInserts = 1000;
    for (std::size_t i = 0; i < kTotalInserts; ++i) {
        cache.put(make_key("query_", static_cast<int>(i)), static_cast<int>(i), 1);
    }
    const auto st = cache.stats();
    REQUIRE(st.size <= 100);
    REQUIRE(st.size + st.evictions == kTotalInserts);
    REQUIRE(st.size == 100 && st.evictions == 900);

    cache.clear();
    REQUIRE(cache.size() == 0);
    cache.reset_stats();
    REQUIRE(cache.stats().hits == 0 && cache.stats().evictions == 0);

    // Requesting more shards than capacity clamps shard_count to capacity.
    search::LRUCache<std::string, int> tiny(3, 16);
    REQUIRE(tiny.shard_count() == 3);
    std::cout << "[PASS] test_sharded_capacity_and_clear\n";
}

void test_concurrent_stress() {
    search::LRUCache<std::string, int> cache(64, 8);
    std::atomic<std::uint64_t> version{1};
    std::vector<std::thread> threads;

    // 1 writer bumping version periodically (simulates live index updates).
    threads.emplace_back([&]() {
        for (int i = 0; i < 40; ++i) {
            version.fetch_add(1, std::memory_order_release);
            if (i % 15 == 0) {
                cache.clear();
            }
        }
    });

    // 16 worker threads performing interleaved get/put/erase across hot keys.
    for (int t = 0; t < 16; ++t) {
        threads.emplace_back([&cache, &version, t]() {
            for (int i = 0; i < 400; ++i) {
                const int val = (t * 3 + i) % 90;
                const std::string key = make_key("q", val);
                const std::uint64_t v = version.load(std::memory_order_acquire);
                auto res = cache.get(key, v);
                if (!res.has_value()) {
                    cache.put(key, val, v);
                } else {
                    REQUIRE(*res == val);
                }
                if (i % 37 == 0) {
                    cache.erase(key);
                }
            }
        });
    }

    for (auto& th : threads) {
        th.join();
    }
    REQUIRE(cache.size() <= 64);
    const auto st = cache.stats();
    REQUIRE(st.hits + st.misses == 16 * 400);
    std::cout << "[PASS] test_concurrent_stress (hits=" << st.hits
              << ", misses=" << st.misses
              << ", stale=" << st.stale_evictions
              << ", evictions=" << st.evictions
              << ", hit_rate=" << st.hit_rate() << ")\n";
}

}  // namespace

int main() {
    test_capacity_zero();
    test_exact_lru_eviction();
    test_version_invalidation();
    test_put_monotonic_version_guard();
    test_term_epoch_opportunistic_pruning();
    test_sharded_capacity_and_clear();
    test_concurrent_stress();
    std::cout << "ALL MILESTONE 2 LRU TESTS PASSED\n";
    return 0;
}