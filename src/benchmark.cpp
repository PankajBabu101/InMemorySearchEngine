#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <numeric>
#include <random>
#include <sstream>
#include <string>
#include <vector>

#include "search_engine.hpp"
#include "thread_pool.hpp"

namespace {

constexpr std::size_t kNumDocs = 5000;
constexpr std::size_t kVocabSize = 600;
constexpr std::size_t kTopicBuckets = 300;
constexpr std::size_t kQueriesPerRun = 8000;
constexpr std::size_t kTopK = 10;
constexpr std::size_t kCacheCap = 1024;
constexpr std::size_t kCacheShards = 16;

struct Corpus {
    std::vector<std::string> docs;
    std::vector<std::string> hot_queries;
};

Corpus generate_corpus() {
    Corpus corpus;
    corpus.docs.reserve(kNumDocs);

    std::mt19937_64 rng(20261225ULL);
    for (std::size_t d = 0; d < kNumDocs; ++d) {
        const std::size_t len = 25 + static_cast<std::size_t>(rng() % 16);  // 25..40 tokens
        std::ostringstream oss;
        oss << "topic" << (d % kTopicBuckets) << ' '
            << "topic" << ((d * 7 + 13) % kTopicBuckets);

        for (std::size_t t = 2; t < len; ++t) {
            // Bias slightly toward first 60 terms so common queries scan substantial posting lists.
            const std::size_t term_id = (rng() % 5 == 0)
                                            ? static_cast<std::size_t>(rng() % 60)
                                            : static_cast<std::size_t>(rng() % kVocabSize);
            oss << " term" << term_id;
        }
        corpus.docs.push_back(oss.str());
    }

    corpus.hot_queries.reserve(32);
    for (std::size_t q = 0; q < 32; ++q) {
        std::ostringstream oss;
        oss << "term" << (q % 20) << " term" << ((q * 3 + 7) % 60)
            << " topic" << ((q * 11) % kTopicBuckets);
        corpus.hot_queries.push_back(oss.str());
    }
    return corpus;
}

void seed_engine(search::SearchEngine& engine, const Corpus& corpus) {
    for (std::size_t i = 0; i < corpus.docs.size(); ++i) {
        engine.add_document("doc_" + std::to_string(i), corpus.docs[i]);
    }
}

std::vector<std::string> build_80_20_queries(const Corpus& corpus, std::uint64_t seed) {
    std::vector<std::string> queries;
    queries.reserve(kQueriesPerRun);
    std::mt19937_64 rng(seed);
    for (std::size_t i = 0; i < kQueriesPerRun; ++i) {
        if ((i % 5) != 0) {
            queries.push_back(corpus.hot_queries[rng() % corpus.hot_queries.size()]);
        } else {
            queries.push_back("coldq" + std::to_string(seed) + "x" + std::to_string(i) +
                              " term" + std::to_string(i % kVocabSize));
        }
    }
    return queries;
}

std::vector<std::string> build_cold_queries() {
    std::vector<std::string> queries;
    queries.reserve(kQueriesPerRun);
    for (std::size_t i = 0; i < kQueriesPerRun; ++i) {
        queries.push_back("uniqueq" + std::to_string(i) + " term" + std::to_string(i % kVocabSize) +
                          " topic" + std::to_string((i * 5) % kTopicBuckets));
    }
    return queries;
}

struct BenchMetrics {
    double qps = 0.0;
    double avg_ms = 0.0;
    double p50_ms = 0.0;
    double p95_ms = 0.0;
    double p99_ms = 0.0;
    search::SearchEngine::CacheStats stats{};
};

double percentile(const std::vector<double>& sorted, double pct) {
    if (sorted.empty()) {
        return 0.0;
    }
    const std::size_t idx = std::min(
        sorted.size() - 1,
        static_cast<std::size_t>((pct / 100.0) * static_cast<double>(sorted.size() - 1) + 0.5));
    return sorted[idx];
}

BenchMetrics summarize(std::vector<double>& lats_ms,
                       double elapsed_s,
                       const search::SearchEngine::CacheStats& stats) {
    std::sort(lats_ms.begin(), lats_ms.end());
    const double sum = std::accumulate(lats_ms.begin(), lats_ms.end(), 0.0);
    BenchMetrics m;
    m.qps = static_cast<double>(lats_ms.size()) / elapsed_s;
    m.avg_ms = lats_ms.empty() ? 0.0 : sum / static_cast<double>(lats_ms.size());
    m.p50_ms = percentile(lats_ms, 50.0);
    m.p95_ms = percentile(lats_ms, 95.0);
    m.p99_ms = percentile(lats_ms, 99.0);
    m.stats = stats;
    return m;
}

BenchMetrics run_single_thread(const Corpus& corpus,
                               const std::vector<std::string>& queries,
                               std::size_t cache_cap,
                               std::size_t cache_shards,
                               std::size_t update_every = 0) {
    search::SearchEngine engine(cache_cap, cache_shards);
    seed_engine(engine, corpus);

    std::vector<double> lats_ms;
    lats_ms.reserve(queries.size());
    std::size_t sink = 0;

    const auto t_start = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < queries.size(); ++i) {
        if (update_every > 0 && i > 0 && (i % update_every) == 0) {
            const std::size_t doc_idx = i % kNumDocs;
            engine.add_document("doc_" + std::to_string(doc_idx),
                                corpus.docs[doc_idx] + " term" + std::to_string(i % 20));
        }
        const auto t0 = std::chrono::steady_clock::now();
        const auto res = engine.search(queries[i], kTopK);
        const auto t1 = std::chrono::steady_clock::now();
        sink += res.size();
        lats_ms.push_back(std::chrono::duration<double, std::milli>(t1 - t0).count());
    }
    const auto t_end = std::chrono::steady_clock::now();
    (void)sink;

    const double elapsed_s = std::chrono::duration<double>(t_end - t_start).count();
    return summarize(lats_ms, elapsed_s, engine.cache_stats());
}

BenchMetrics run_pool_scaling(const Corpus& corpus,
                              const std::vector<std::string>& queries,
                              std::size_t num_workers,
                              std::size_t cache_cap,
                              std::size_t cache_shards) {
    search::SearchEngine engine(cache_cap, cache_shards);
    seed_engine(engine, corpus);

    search::ThreadPool pool(num_workers, queries.size());
    std::vector<double> lats_ms(queries.size(), 0.0);
    std::atomic<std::size_t> remaining{queries.size()};
    std::atomic<std::size_t> sink{0};
    std::mutex done_mutex;
    std::condition_variable done_cv;

    const auto t_start = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < queries.size(); ++i) {
        pool.enqueue([&, i]() {
            const auto t0 = std::chrono::steady_clock::now();
            const auto res = engine.search(queries[i], kTopK);
            const auto t1 = std::chrono::steady_clock::now();
            lats_ms[i] = std::chrono::duration<double, std::milli>(t1 - t0).count();
            sink.fetch_add(res.size(), std::memory_order_relaxed);
            if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                std::lock_guard<std::mutex> lock(done_mutex);
                done_cv.notify_one();
            }
        });
    }
    {
        std::unique_lock<std::mutex> lock(done_mutex);
        done_cv.wait(lock, [&]() { return remaining.load(std::memory_order_acquire) == 0; });
    }
    const auto t_end = std::chrono::steady_clock::now();
    pool.shutdown();
    (void)sink.load(std::memory_order_relaxed);

    const double elapsed_s = std::chrono::duration<double>(t_end - t_start).count();
    return summarize(lats_ms, elapsed_s, engine.cache_stats());
}

void print_row(const std::string& label, const BenchMetrics& m) {
    std::cout << "| " << std::left << std::setw(34) << label
              << " | " << std::right << std::setw(9) << std::fixed << std::setprecision(1) << m.qps
              << " | " << std::setw(7) << std::setprecision(4) << m.avg_ms
              << " | " << std::setw(7) << m.p50_ms
              << " | " << std::setw(7) << m.p95_ms
              << " | " << std::setw(7) << m.p99_ms
              << " | " << std::setw(6) << std::setprecision(2) << (m.stats.hit_rate() * 100.0) << "%"
              << " | " << std::setw(7) << m.stats.evictions
              << " | " << std::setw(15) << m.stats.stale_evictions << " |\n";
}

void print_header(const std::string& title) {
    std::cout << "\n=== " << title << " ===\n";
    std::cout << "| Workload                           |       QPS | avg(ms) | p50(ms) | p95(ms) | p99(ms) |    hit% | evicts  | stale_evictions |\n";
    std::cout << "|------------------------------------|----------:|--------:|--------:|--------:|--------:|--------:|--------:|----------------:|\n";
}

}  // namespace

int main() {
    const Corpus corpus = generate_corpus();
    const auto queries_80_20 = build_80_20_queries(corpus, 101ULL);
    const auto queries_cold = build_cold_queries();

    std::cout << "InMemorySearchEngine Benchmark (docs=" << kNumDocs
              << ", vocab=" << kVocabSize
              << ", topics=" << kTopicBuckets
              << ", queries=" << kQueriesPerRun
              << ", top_k=" << kTopK
              << ", cache_cap=" << kCacheCap
              << ", cache_shards=" << kCacheShards << ")\n";

    // 1. LRU ON vs OFF (1 thread, 80/20 hot/cold)
    print_header("1. Single-Thread LRU ON vs OFF (80/20 hot/cold)");
    const BenchMetrics lru_off = run_single_thread(corpus, queries_80_20, 0, 1);
    const BenchMetrics lru_on = run_single_thread(corpus, queries_80_20, kCacheCap, kCacheShards);
    print_row("1T LRU OFF (cap=0)", lru_off);
    print_row("1T LRU ON (cap=1024, shards=16)", lru_on);
    std::cout << "1T Speedup (LRU ON vs OFF): " << std::fixed << std::setprecision(2)
              << (lru_on.qps / lru_off.qps) << "x\n";

    // 2. ThreadPool scaling (1, 4, 8, 16 workers) for both LRU OFF and LRU ON
    print_header("2. ThreadPool Scaling (1, 4, 8, 16 workers, 80/20 hot/cold)");
    for (std::size_t workers : {std::size_t{1}, std::size_t{4}, std::size_t{8}, std::size_t{16}}) {
        const BenchMetrics off = run_pool_scaling(corpus, queries_80_20, workers, 0, 1);
        print_row(std::to_string(workers) + "T Pool LRU OFF", off);
    }
    for (std::size_t workers : {std::size_t{1}, std::size_t{4}, std::size_t{8}, std::size_t{16}}) {
        const BenchMetrics on = run_pool_scaling(corpus, queries_80_20, workers, kCacheCap, kCacheShards);
        print_row(std::to_string(workers) + "T Pool LRU ON", on);
    }

    // 3. Cold unique vs Warm 80/20 vs Periodic updates (every 200 and every 25 queries)
    print_header("3. Cold vs Warm 80/20 vs Periodic Updates (stale_evictions)");
    const BenchMetrics cold_m = run_single_thread(corpus, queries_cold, kCacheCap, kCacheShards, 0);
    const BenchMetrics warm_m = run_single_thread(corpus, queries_80_20, kCacheCap, kCacheShards, 0);
    const BenchMetrics upd_200 = run_single_thread(corpus, queries_80_20, kCacheCap, kCacheShards, 200);
    const BenchMetrics upd_25 = run_single_thread(corpus, queries_80_20, kCacheCap, kCacheShards, 25);
    print_row("Cold unique queries", cold_m);
    print_row("Warm 80/20 queries", warm_m);
    print_row("Mixed 80/20 + update every 200", upd_200);
    print_row("Mixed 80/20 + update every 25", upd_25);

    return 0;
}
