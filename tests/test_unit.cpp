#include <atomic>
#include <cmath>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "inverted_index.hpp"
#include "tokenizer.hpp"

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

bool approx_equal(double a, double b, double eps = 1e-12) {
    return std::abs(a - b) <= eps;
}

void test_tokenizer_and_stop_words() {
    const std::vector<std::string> tokens =
        search::Tokenizer::tokenize("The C++20 Engine is fast, reliable, AND in-memory! 100%");
    const std::vector<std::string> expected = {
        "c", "20", "engine", "fast", "reliable", "memory", "100"
    };
    CHECK(tokens == expected);

    // Stop words only -> empty token list and empty canonical key
    CHECK(search::Tokenizer::tokenize("the and of in to for with").empty());
    CHECK(search::Tokenizer::canonical_query_key("the and of in to for with").empty());

    // Duplicate non-stop words are preserved by tokenize() for TF counting
    const std::vector<std::string> dup_tokens =
        search::Tokenizer::tokenize("Rust, rust! A distributed, Distributed system.");
    const std::vector<std::string> expected_dup = {
        "rust", "rust", "distributed", "distributed", "system"
    };
    CHECK(dup_tokens == expected_dup);

    // Canonical sorted query key sorts, deduplicates, and strips stop words
    CHECK(search::Tokenizer::canonical_query_key("The zebra and apple, zebra!") == "apple zebra");
    CHECK(search::Tokenizer::canonical_query_key(dup_tokens) == "distributed rust system");
}

void test_bm25_rare_vs_common_ranking() {
    search::InvertedIndex idx;
    idx.add_document("d_common_1", "database engine");
    idx.add_document("d_common_2", "database query");
    idx.add_document("d_common_3", "database storage");
    idx.add_document("d_rare", "consensus shard");

    // N = 4, avg_doc_len = 2.0, every doc has doc_len = 2 -> length norm is 1.0 and tf = 1 -> BM25 = idf.
    // "database" has df = 3 -> idf = ln(1 + (4 - 3 + 0.5)/(3 + 0.5)) = ln(10/7)
    // "consensus" has df = 1 -> idf = ln(1 + (4 - 1 + 0.5)/(1 + 0.5)) = ln(10/3)
    const auto results = idx.search("database consensus", 4);
    CHECK(results.size() == 4);
    CHECK(results[0].doc_id == "d_rare");

    const double expected_rare = std::log(1.0 + 3.5 / 1.5);
    const double expected_common = std::log(1.0 + 1.5 / 3.5);
    CHECK(approx_equal(results[0].score, expected_rare));
    CHECK(approx_equal(results[1].score, expected_common));
    CHECK(results[0].score > results[1].score);

    // Query with higher TF boost: add a doc with tf=2, doc_len=2 (N=5, avg_dl=2.0).
    idx.add_document("d_rare_twice", "consensus consensus");
    const auto boosted = idx.search("consensus", 5);
    CHECK(boosted.size() == 2);
    CHECK(boosted[0].doc_id == "d_rare_twice");
    CHECK(boosted[1].doc_id == "d_rare");
    CHECK(boosted[0].score > boosted[1].score);
}

void test_bm25_length_normalization_and_avg_doc_len() {
    search::InvertedIndex idx;
    CHECK(approx_equal(idx.avg_doc_len(), 0.0));

    // Concise exact match (doc_len = 1) vs long noisy docs (doc_len = 20 and 40).
    idx.add_document("concise", "consensus");
    CHECK(idx.doc_length("concise") == 1);
    CHECK(approx_equal(idx.avg_doc_len(), 1.0));

    std::string medium_text = "consensus";
    for (int i = 0; i < 19; ++i) {
        medium_text += " noise" + std::to_string(i);
    }
    idx.add_document("medium", medium_text);
    CHECK(idx.doc_length("medium") == 20);
    CHECK(approx_equal(idx.avg_doc_len(), 10.5));

    // Even with tf = 2, a 40-token doc has heavier length penalty than concise tf = 1, doc_len = 1.
    std::string bloated_text = "consensus consensus";
    for (int i = 0; i < 38; ++i) {
        bloated_text += " filler" + std::to_string(i);
    }
    idx.add_document("bloated", bloated_text);
    CHECK(idx.doc_length("bloated") == 40);
    CHECK(approx_equal(idx.avg_doc_len(), (1.0 + 20.0 + 40.0) / 3.0));

    const auto ranked = idx.search("consensus", 3);
    CHECK(ranked.size() == 3);
    CHECK(ranked[0].doc_id == "concise");
    CHECK(ranked[0].score > ranked[1].score);
    CHECK(ranked[1].score > ranked[2].score);

    // Overwriting "medium" changes avg_doc_len accurately without drift.
    idx.add_document("medium", "short");
    CHECK(idx.doc_length("medium") == 1);
    CHECK(approx_equal(idx.avg_doc_len(), (1.0 + 1.0 + 40.0) / 3.0));

    // Removing all docs resets avg_doc_len back to 0.0 cleanly.
    CHECK(idx.remove_document("concise"));
    CHECK(idx.remove_document("medium"));
    CHECK(idx.remove_document("bloated"));
    CHECK(idx.document_count() == 0);
    CHECK(approx_equal(idx.avg_doc_len(), 0.0));
}

void test_top_k_min_heap_and_tie_breaking() {
    search::InvertedIndex idx;
    // Insert docs out of lexicographic order with identical scores for "signal"
    idx.add_document("doc_d", "signal noise");
    idx.add_document("doc_b", "signal alpha");
    idx.add_document("doc_e", "signal beta");
    idx.add_document("doc_a", "signal gamma");
    idx.add_document("doc_c", "signal delta");

    CHECK(idx.search("signal", 0).empty());
    CHECK(idx.search("and the of", 5).empty());
    CHECK(idx.search("nonexistent", 5).empty());

    // Top-3 must keep doc_a, doc_b, doc_c in exact ascending doc_id order
    const auto top3 = idx.search("signal", 3);
    CHECK(top3.size() == 3);
    CHECK(top3[0].doc_id == "doc_a");
    CHECK(top3[1].doc_id == "doc_b");
    CHECK(top3[2].doc_id == "doc_c");
    CHECK(approx_equal(top3[0].score, top3[1].score));
    CHECK(approx_equal(top3[1].score, top3[2].score));

    // Top-K where K > total matches returns all 5 in deterministic doc_id order
    const auto top10 = idx.search("signal", 10);
    CHECK(top10.size() == 5);
    CHECK(top10[0].doc_id == "doc_a");
    CHECK(top10[1].doc_id == "doc_b");
    CHECK(top10[2].doc_id == "doc_c");
    CHECK(top10[3].doc_id == "doc_d");
    CHECK(top10[4].doc_id == "doc_e");

    // Verify mixed-score + tie-break ordering
    idx.add_document("doc_top_b", "signal signal");
    idx.add_document("doc_top_a", "signal signal");
    const auto top4 = idx.search("signal", 4);
    CHECK(top4.size() == 4);
    CHECK(top4[0].doc_id == "doc_top_a");
    CHECK(top4[1].doc_id == "doc_top_b");
    CHECK(top4[2].doc_id == "doc_a");
    CHECK(top4[3].doc_id == "doc_b");
}

void test_document_removal_and_replacement() {
    search::InvertedIndex idx;
    idx.add_document("d1", "alpha beta");
    idx.add_document("d2", "alpha gamma");
    idx.add_document("d3", "delta");

    CHECK(idx.document_count() == 3);
    CHECK(idx.vocabulary_size() == 4);  // alpha, beta, gamma, delta
    CHECK(idx.document_frequency("alpha") == 2);
    CHECK(idx.document_frequency("beta") == 1);
    CHECK(idx.document_frequency("gamma") == 1);
    CHECK(idx.document_frequency("delta") == 1);

    // Replace d1: "beta" disappears cleanly, "epsilon" appears, N stays 3
    idx.add_document("d1", "alpha epsilon");
    CHECK(idx.document_count() == 3);
    CHECK(idx.document_frequency("beta") == 0);
    CHECK(idx.document_frequency("epsilon") == 1);
    CHECK(idx.document_frequency("alpha") == 2);
    CHECK(idx.search("beta", 5).empty());
    CHECK(idx.get_document_text("d1") == "alpha epsilon");

    // Remove d2: N drops to 2, df(alpha) drops to 1, "gamma" removed from vocabulary
    CHECK(idx.remove_document("d2"));
    CHECK(!idx.remove_document("d2"));  // Idempotent on missing doc
    CHECK(idx.document_count() == 2);
    CHECK(idx.contains("d1"));
    CHECK(!idx.contains("d2"));
    CHECK(idx.document_frequency("alpha") == 1);
    CHECK(idx.document_frequency("gamma") == 0);
    CHECK(idx.vocabulary_size() == 3);  // alpha, epsilon, delta
    CHECK(idx.search("gamma", 5).empty());

    // BM25 after removal: N=2, df(alpha)=1, doc_len(d1)=2, doc_len(d3)=1 -> avg_dl=1.5
    const auto res = idx.search("alpha", 5);
    CHECK(res.size() == 1);
    CHECK(res[0].doc_id == "d1");
    const double expected_idf = search::InvertedIndex::bm25_idf(2, 1);
    const double expected_tf_norm =
        (1.0 * (search::InvertedIndex::kBm25K1 + 1.0)) /
        (1.0 + search::InvertedIndex::kBm25K1 *
                   (1.0 - search::InvertedIndex::kBm25B +
                    search::InvertedIndex::kBm25B * (2.0 / 1.5)));
    CHECK(approx_equal(res[0].score, expected_idf * expected_tf_norm));
}

void test_concurrent_shared_mutex_under_tsan() {
    search::InvertedIndex idx;
    for (int i = 0; i < 20; ++i) {
        idx.add_document("seed_" + std::to_string(i), "distributed consensus search index");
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
                const std::string id = "w" + std::to_string(w) + "_d" + std::to_string(i % 10);
                idx.add_document(id, "distributed cache vector term_" + std::to_string(w));
                if (i % 3 == 0) {
                    idx.remove_document(id);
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
                const auto res = idx.search("distributed consensus term_" + std::to_string(r % 4), 5);
                CHECK(res.size() <= 5);
                for (std::size_t j = 1; j < res.size(); ++j) {
                    CHECK(res[j - 1].score > res[j].score ||
                          (res[j - 1].score == res[j].score && res[j - 1].doc_id < res[j].doc_id));
                }
                CHECK(idx.document_count() >= 20);
                (void)idx.vocabulary_size();
                (void)idx.document_frequency("distributed");
            }
        });
    }

    start.store(true, std::memory_order_release);
    for (auto& t : threads) {
        t.join();
    }
}

}  // namespace

int main() {
    test_tokenizer_and_stop_words();
    test_bm25_rare_vs_common_ranking();
    test_bm25_length_normalization_and_avg_doc_len();
    test_top_k_min_heap_and_tie_breaking();
    test_document_removal_and_replacement();
    test_concurrent_shared_mutex_under_tsan();
    std::cout << "All Milestone 1 InMemorySearchEngine unit & TSan tests passed!" << std::endl;
    return 0;
}
