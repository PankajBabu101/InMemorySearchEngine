#include <atomic>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "lru_cache.hpp"
#include "search_engine.hpp"

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            const std::string msg = std::string("CHECK FAILED at ") + __FILE__ + \
                                    ":" + std::to_string(__LINE__) + ": " +      \
                                    #cond + "\n";                                \
            std::cerr << msg << std::flush;                                      \
            std::exit(1);                                                        \
        }                                                                        \
    } while (0)

namespace {

void test_search_engine_canonical_cache_hits_and_k_isolation() {
    // 1 shard ensures deterministic global LRU eviction across capacity=2.
    search::SearchEngine engine(2, 1);
    engine.add_document("d1", "distributed consensus engine");
    engine.add_document("d2", "distributed search cache");
    engine.add_document("d3", "consensus raft");

    // 1. Miss on first query
    const auto r1 = engine.search("Distributed, Systems? Consensus!", 5);
    CHECK(!r1.empty());
    CHECK(r1[0].doc_id == "d1");
    auto s = engine.cache_stats();
    CHECK(s.misses == 1 && s.hits == 0 && s.size == 1);

    // 2. Equivalent query (different order, casing, punctuation, stop words) -> HIT
    const auto r2 = engine.search("the CONSENSUS and systems of distributed", 5);
    CHECK(r2.size() == r1.size());
    CHECK(r2[0].doc_id == r1[0].doc_id);
    s = engine.cache_stats();
    CHECK(s.misses == 1 && s.hits == 1 && s.size == 1);

    // 3. Same canonical query but different K -> MISS (isolated cache entry)
    const auto r3 = engine.search("consensus distributed systems", 1);
    CHECK(r3.size() == 1);
    CHECK(r3[0].doc_id == "d1");
    s = engine.cache_stats();
    CHECK(s.misses == 2 && s.hits == 1 && s.size == 2);

    // 4. Third distinct query triggers LRU eviction (capacity=2)
    const auto r4 = engine.search("raft", 5);
    CHECK(r4.size() == 1 && r4[0].doc_id == "d3");
    s = engine.cache_stats();
    CHECK(s.misses == 3 && s.hits == 1 && s.evictions == 1 && s.size == 2);
}

void test_search_engine_lazy_version_invalidation() {
    search::SearchEngine engine(16, 4);
    engine.add_document("d1", "search engine");
    engine.add_document("d2", "search cache");

    // Populate cache and verify hit
    const auto before = engine.search("cache", 5);
    CHECK(before.size() == 1 && before[0].doc_id == "d2");
    CHECK(engine.search("cache", 5).size() == 1);
    CHECK(engine.cache_stats().hits == 1);
    CHECK(engine.cache_stats().misses == 1);

    // Removing non-existent doc must NOT bump version or cause stale eviction
    const std::uint64_t ver_before = engine.index_version();
    CHECK(!engine.remove_document("does_not_exist"));
    CHECK(engine.index_version() == ver_before);
    CHECK(engine.search("cache", 5).size() == 1);
    CHECK(engine.cache_stats().hits == 2);

    // Adding a document matching "cache" bumps version -> next search lazily evicts stale entry
    engine.add_document("d3", "cache cache ultra");
    CHECK(engine.index_version() == ver_before + 1);
    const auto after_add = engine.search("cache", 5);
    CHECK(after_add.size() == 2);
    CHECK(after_add[0].doc_id == "d3");
    auto st = engine.cache_stats();
    CHECK(st.stale_evictions == 1 && st.misses == 2);

    // Cache hit again at new version, then remove d3 -> lazy stale eviction
    CHECK(engine.search("cache", 5).size() == 2);
    CHECK(engine.cache_stats().hits == 3);
    CHECK(engine.remove_document("d3"));
    const auto after_del = engine.search("cache", 5);
    CHECK(after_del.size() == 1 && after_del[0].doc_id == "d2");
    CHECK(engine.cache_stats().stale_evictions == 2);

    // Replace existing doc d2 with non-matching text -> stale entry purged lazily, returns empty
    engine.add_document("d2", "nothing here");
    CHECK(engine.search("cache", 5).empty());
    CHECK(engine.cache_stats().stale_evictions == 3);

    // Capacity 0 disables caching cleanly without throwing
    search::SearchEngine uncached(0, 4);
    uncached.add_document("x", "hello world");
    CHECK(uncached.search("hello", 5).size() == 1);
    CHECK(uncached.cache_stats().capacity == 0 && uncached.cache_stats().size == 0);
}

void test_per_term_epoch_isolation() {
    search::SearchEngine engine(64, 4);
    engine.add_document("d1", "distributed consensus engine");
    engine.add_document("d2", "sharded lru cache");

    // Seed both independent queries into the cache.
    CHECK(engine.search("consensus", 5).size() == 1);
    CHECK(engine.search("cache", 5).size() == 1);
    CHECK(engine.search("consensus", 5).size() == 1);
    CHECK(engine.search("cache", 5).size() == 1);
    auto st = engine.cache_stats();
    CHECK(st.hits == 2 && st.misses == 2 && st.stale_evictions == 0);

    // Mutate only "consensus" and "raft": "cache" must stay a warm hit!
    engine.add_document("d3", "consensus raft");
    CHECK(engine.search("cache", 5).size() == 1);
    st = engine.cache_stats();
    CHECK(st.hits == 3 && st.stale_evictions == 0);

    // "consensus" now reflects d3 and registers a stale eviction.
    CHECK(engine.search("consensus", 5).size() == 2);
    st = engine.cache_stats();
    CHECK(st.stale_evictions == 1 && st.misses == 3);

    // Overwriting d3 to remove "consensus" must invalidate "consensus" again while keeping "cache" warm.
    engine.add_document("d3", "raft storage");
    CHECK(engine.search("cache", 5).size() == 1);
    st = engine.cache_stats();
    CHECK(st.hits == 4 && st.stale_evictions == 1);

    const auto cons_after = engine.search("consensus", 5);
    CHECK(cons_after.size() == 1 && cons_after[0].doc_id == "d1");
    st = engine.cache_stats();
    CHECK(st.stale_evictions == 2 && st.misses == 4);
}

void test_search_engine_concurrent_tsan() {
    search::SearchEngine engine(16, 4);  // Sharded cache under concurrent mutations & evictions
    for (int i = 0; i < 16; ++i) {
        engine.add_document("seed_" + std::to_string(i), "distributed search engine consensus");
    }

    std::atomic<bool> start{false};
    constexpr int kWriters = 4;
    constexpr int kReaders = 8;
    constexpr int kIters = 200;

    std::vector<std::thread> threads;
    for (int w = 0; w < kWriters; ++w) {
        threads.emplace_back([&, w]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < kIters; ++i) {
                const std::string id = "dyn_" + std::to_string(w) + "_" + std::to_string(i % 6);
                engine.add_document(id, "distributed vector lru term_" + std::to_string(w));
                if (i % 3 == 0) {
                    engine.remove_document(id);
                }
            }
        });
    }

    for (int r = 0; r < kReaders; ++r) {
        threads.emplace_back([&, r]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < kIters; ++i) {
                const std::string q = (i % 2 == 0)
                                          ? ("distributed term_" + std::to_string(r % 4))
                                          : ("term_" + std::to_string(r % 4) + " and distributed");
                const auto res = engine.search(q, 5);
                CHECK(res.size() <= 5);
                for (std::size_t j = 1; j < res.size(); ++j) {
                    CHECK(res[j - 1].score > res[j].score ||
                          (res[j - 1].score == res[j].score && res[j - 1].doc_id < res[j].doc_id));
                }
                (void)engine.cache_stats();
                CHECK(engine.document_count() >= 16);
            }
        });
    }

    start.store(true, std::memory_order_release);
    for (auto& t : threads) {
        t.join();
    }

    // Subsequent writes bump version and fresh searches reflect exact final state
    engine.add_document("final_rare_doc", "ultrararetoken");
    const auto final_res = engine.search("ultrararetoken", 3);
    CHECK(final_res.size() == 1 && final_res[0].doc_id == "final_rare_doc");
}

}  // namespace

int main() {
    test_search_engine_canonical_cache_hits_and_k_isolation();
    test_search_engine_lazy_version_invalidation();
    test_per_term_epoch_isolation();
    test_search_engine_concurrent_tsan();
    std::cout << "All Milestone 2 SearchEngine & sharded LRU integration tests passed!" << std::endl;
    return 0;
}
