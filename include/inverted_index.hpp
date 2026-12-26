#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <queue>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "tokenizer.hpp"
#include "wal.hpp"

namespace search {

/**
 * @brief Thread-safe in-memory inverted index supporting Okapi BM25 top-K search
 *        and per-term epoch invalidation.
 *
 * Uses std::shared_mutex so concurrent searches execute in parallel under shared_lock
 * while add_document() / remove_document() update postings, avg_doc_len, global version_,
 * and affected hashed term-epoch buckets under unique_lock.
 */
class InvertedIndex {
public:
    static constexpr double kBm25K1 = 1.2;
    static constexpr double kBm25B = 0.75;
    static constexpr std::size_t kTermEpochBuckets = 8192;

    using TermEpochs = std::vector<std::pair<std::size_t, std::uint64_t>>;

    struct Posting {
        std::string doc_id;
        std::size_t tf = 0;
        std::size_t doc_len = 0;
    };

    struct SearchResult {
        std::string doc_id;
        double score = 0.0;
    };

    struct VersionedResults {
        std::vector<SearchResult> results;
        std::uint64_t version = 0;
        TermEpochs term_epochs;
    };

    explicit InvertedIndex(WAL* wal = nullptr) : wal_(wal) {}
    ~InvertedIndex() = default;

    InvertedIndex(const InvertedIndex&) = delete;
    InvertedIndex& operator=(const InvertedIndex&) = delete;
    InvertedIndex(InvertedIndex&&) = delete;
    InvertedIndex& operator=(InvertedIndex&&) = delete;

    static std::size_t term_bucket(std::string_view term) noexcept {
        constexpr std::uint64_t kOffsetBasis = 14695981039346656037ULL;
        constexpr std::uint64_t kPrime = 1099511628211ULL;
        std::uint64_t hash = kOffsetBasis;
        for (unsigned char ch : term) {
            hash ^= ch;
            hash *= kPrime;
        }
        return static_cast<std::size_t>(hash & (kTermEpochBuckets - 1));
    }

    static double bm25_idf(std::size_t num_docs, std::size_t doc_freq) noexcept {
        const double n = static_cast<double>(num_docs);
        const double df = static_cast<double>(doc_freq);
        return std::log(1.0 + (n - df + 0.5) / (df + 0.5));
    }

    /**
     * @brief Index a new document or replace an existing document with the same doc_id.
     */
    void add_document(const std::string& doc_id, std::string text) {
        if (doc_id.empty()) {
            throw std::invalid_argument("doc_id must not be empty");
        }

        const std::vector<std::string> tokens = Tokenizer::tokenize(text);
        const std::size_t new_len = tokens.size();
        std::unordered_map<std::string, std::size_t> term_freqs;
        term_freqs.reserve(tokens.size());
        for (const std::string& term : tokens) {
            ++term_freqs[term];
        }

        std::vector<std::size_t> affected_buckets;
        affected_buckets.reserve(term_freqs.size() * 2);
        for (const auto& [term, _] : term_freqs) {
            affected_buckets.push_back(term_bucket(term));
        }

        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (wal_ != nullptr) {
            wal_->append_index(doc_id, text);
        }
        apply_index_locked(doc_id, std::move(text), std::move(term_freqs), new_len, &affected_buckets);

        bump_buckets(affected_buckets);
        version_.fetch_add(1, std::memory_order_release);

        if (wal_ != nullptr && wal_->should_compact()) {
            compact_wal_locked();
        }
    }

    /**
     * @brief Remove a document and purge all its postings, pruning empty terms.
     * @return true if doc_id existed and was removed, false otherwise.
     */
    bool remove_document(const std::string& doc_id) {
        std::vector<std::size_t> affected_buckets;
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (documents_.find(doc_id) == documents_.end()) {
            return false;
        }
        if (wal_ != nullptr) {
            wal_->append_del(doc_id);
        }
        const bool removed = remove_document_locked(doc_id, &affected_buckets);
        if (removed) {
            bump_buckets(affected_buckets);
            version_.fetch_add(1, std::memory_order_release);
            if (wal_ != nullptr && wal_->should_compact()) {
                compact_wal_locked();
            }
        }
        return removed;
    }

    /**
     * @brief Rebuild in-memory index state from WAL snapshot + append log.
     */
    WAL::ReplayStats recover_from_wal() {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (wal_ == nullptr) {
            return {};
        }
        documents_.clear();
        index_.clear();
        total_doc_len_ = 0;

        const WAL::ReplayStats stats = wal_->replay([this](WAL::Op op, std::string doc_id, std::string text) {
            if (op == WAL::Op::Index) {
                const std::vector<std::string> tokens = Tokenizer::tokenize(text);
                const std::size_t new_len = tokens.size();
                std::unordered_map<std::string, std::size_t> term_freqs;
                term_freqs.reserve(tokens.size());
                for (const std::string& term : tokens) {
                    ++term_freqs[term];
                }
                apply_index_locked(doc_id, std::move(text), std::move(term_freqs), new_len, nullptr);
                version_.fetch_add(1, std::memory_order_release);
            } else if (op == WAL::Op::Del) {
                if (remove_document_locked(doc_id, nullptr)) {
                    version_.fetch_add(1, std::memory_order_release);
                }
            }
        });

        for (auto& epoch : term_epochs_) {
            epoch.fetch_add(1, std::memory_order_release);
        }
        return stats;
    }

    /**
     * @brief Remove all indexed documents and postings.
     */
    void clear() {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        documents_.clear();
        index_.clear();
        total_doc_len_ = 0;
        if (wal_ != nullptr) {
            wal_->compact({});
        }
        for (auto& epoch : term_epochs_) {
            epoch.fetch_add(1, std::memory_order_release);
        }
        version_.fetch_add(1, std::memory_order_release);
    }

    std::uint64_t version() const noexcept {
        return version_.load(std::memory_order_acquire);
    }

    bool term_epochs_match(const TermEpochs& signature) const noexcept {
        for (const auto& [bucket, expected_epoch] : signature) {
            if (bucket >= kTermEpochBuckets ||
                term_epochs_[bucket].load(std::memory_order_acquire) != expected_epoch) {
                return false;
            }
        }
        return true;
    }

    /**
     * @brief Rank matching documents via Okapi BM25 from pre-tokenized sorted unique query terms,
     * returning top-K results, global version, and the term-epoch signature observed under shared_lock.
     */
    VersionedResults search_with_epochs(const std::vector<std::string>& query_terms,
                                          std::size_t k) const {
        if (k == 0 || query_terms.empty()) {
            return {{}, version_.load(std::memory_order_acquire), {}};
        }

        std::vector<std::size_t> buckets;
        buckets.reserve(query_terms.size());
        for (const std::string& term : query_terms) {
            buckets.push_back(term_bucket(term));
        }
        std::sort(buckets.begin(), buckets.end());
        buckets.erase(std::unique(buckets.begin(), buckets.end()), buckets.end());

        std::unordered_map<std::string, double> scores;
        std::uint64_t observed_version = 0;
        TermEpochs observed_epochs;
        observed_epochs.reserve(buckets.size());

        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            observed_version = version_.load(std::memory_order_acquire);
            for (const std::size_t b : buckets) {
                observed_epochs.emplace_back(b, term_epochs_[b].load(std::memory_order_acquire));
            }
            if (documents_.empty()) {
                return {{}, observed_version, std::move(observed_epochs)};
            }

            const std::size_t num_docs = documents_.size();
            const double avg_dl =
                static_cast<double>(total_doc_len_) / static_cast<double>(num_docs);
            const double norm_const = kBm25K1 * (1.0 - kBm25B);
            const double norm_slope = (avg_dl > 0.0) ? (kBm25K1 * kBm25B / avg_dl) : 0.0;

            for (const std::string& term : query_terms) {
                const auto it = index_.find(term);
                if (it == index_.end() || it->second.empty()) {
                    continue;
                }
                const double term_scale = bm25_idf(num_docs, it->second.size()) * (kBm25K1 + 1.0);

                for (const Posting& posting : it->second) {
                    const double tf = static_cast<double>(posting.tf);
                    const double denom =
                        tf + norm_const + norm_slope * static_cast<double>(posting.doc_len);
                    scores[posting.doc_id] += term_scale * (tf / denom);
                }
            }
        }

        if (scores.empty()) {
            return {{}, observed_version, std::move(observed_epochs)};
        }

        auto is_better = [](const SearchResult& a, const SearchResult& b) {
            if (a.score != b.score) {
                return a.score > b.score;
            }
            return a.doc_id < b.doc_id;
        };

        std::priority_queue<SearchResult, std::vector<SearchResult>, decltype(is_better)> min_heap(
            is_better);
        for (const auto& [doc_id, score] : scores) {
            SearchResult candidate{doc_id, score};
            if (min_heap.size() < k) {
                min_heap.push(std::move(candidate));
            } else if (is_better(candidate, min_heap.top())) {
                min_heap.pop();
                min_heap.push(std::move(candidate));
            }
        }

        std::vector<SearchResult> results;
        results.reserve(min_heap.size());
        while (!min_heap.empty()) {
            results.push_back(min_heap.top());
            min_heap.pop();
        }
        std::reverse(results.begin(), results.end());
        return {std::move(results), observed_version, std::move(observed_epochs)};
    }

    VersionedResults search_with_version(std::string_view query, std::size_t k) const {
        if (k == 0) {
            return {{}, version_.load(std::memory_order_acquire), {}};
        }
        const std::vector<std::string> query_terms = Tokenizer::unique_terms(query);
        return search_with_epochs(query_terms, k);
    }

    /**
     * @brief Rank matching documents via Okapi BM25 and extract top-K with a min-heap.
     *
     * Ties on equal scores are broken deterministically by doc_id ascending.
     */
    std::vector<SearchResult> search(std::string_view query, std::size_t k) const {
        return search_with_version(query, k).results;
    }

    std::size_t document_count() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return documents_.size();
    }

    std::size_t vocabulary_size() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return index_.size();
    }

    double avg_doc_len() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return documents_.empty()
                   ? 0.0
                   : static_cast<double>(total_doc_len_) / static_cast<double>(documents_.size());
    }

    std::optional<std::size_t> doc_length(const std::string& doc_id) const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = documents_.find(doc_id);
        if (it == documents_.end()) {
            return std::nullopt;
        }
        return it->second.doc_len;
    }

    std::size_t document_frequency(std::string_view term) const {
        const std::vector<std::string> tokens = Tokenizer::tokenize(term);
        if (tokens.size() != 1) {
            return 0;
        }
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = index_.find(tokens[0]);
        return (it == index_.end()) ? 0 : it->second.size();
    }

    bool contains(const std::string& doc_id) const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return documents_.find(doc_id) != documents_.end();
    }

    std::optional<std::string> get_document_text(const std::string& doc_id) const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = documents_.find(doc_id);
        if (it == documents_.end()) {
            return std::nullopt;
        }
        return it->second.text;
    }

private:
    struct Document {
        std::string doc_id;
        std::string text;
        std::size_t doc_len = 0;
        std::unordered_map<std::string, std::size_t> term_freqs;
    };

    void apply_index_locked(const std::string& doc_id,
                            std::string text,
                            std::unordered_map<std::string, std::size_t> term_freqs,
                            std::size_t new_len,
                            std::vector<std::size_t>* affected_buckets) {
        remove_document_locked(doc_id, affected_buckets);
        for (const auto& [term, tf] : term_freqs) {
            index_[term].push_back(Posting{doc_id, tf, new_len});
        }
        total_doc_len_ += new_len;
        documents_.emplace(doc_id, Document{doc_id, std::move(text), new_len, std::move(term_freqs)});
    }

    void compact_wal_locked() {
        std::vector<std::pair<std::string, std::string>> snapshot_docs;
        snapshot_docs.reserve(documents_.size());
        for (const auto& [id, doc] : documents_) {
            snapshot_docs.emplace_back(id, doc.text);
        }
        wal_->compact(snapshot_docs);
    }

    void bump_buckets(std::vector<std::size_t>& buckets) noexcept {
        std::sort(buckets.begin(), buckets.end());
        buckets.erase(std::unique(buckets.begin(), buckets.end()), buckets.end());
        for (const std::size_t b : buckets) {
            term_epochs_[b].fetch_add(1, std::memory_order_release);
        }
    }

    bool remove_document_locked(const std::string& doc_id,
                                std::vector<std::size_t>* affected_buckets) {
        const auto doc_it = documents_.find(doc_id);
        if (doc_it == documents_.end()) {
            return false;
        }

        total_doc_len_ -= doc_it->second.doc_len;
        for (const auto& [term, _] : doc_it->second.term_freqs) {
            if (affected_buckets != nullptr) {
                affected_buckets->push_back(term_bucket(term));
            }
            const auto idx_it = index_.find(term);
            if (idx_it == index_.end()) {
                continue;
            }
            auto& postings = idx_it->second;
            for (std::size_t i = 0; i < postings.size(); ++i) {
                if (postings[i].doc_id == doc_id) {
                    postings[i] = std::move(postings.back());
                    postings.pop_back();
                    break;
                }
            }
            if (postings.empty()) {
                index_.erase(idx_it);
            }
        }

        documents_.erase(doc_it);
        return true;
    }

    WAL* wal_ = nullptr;
    mutable std::shared_mutex mutex_;
    std::atomic<std::uint64_t> version_{0};
    std::array<std::atomic<std::uint64_t>, kTermEpochBuckets> term_epochs_{};
    std::size_t total_doc_len_ = 0;
    std::unordered_map<std::string, Document> documents_;
    std::unordered_map<std::string, std::vector<Posting>> index_;
};

}  // namespace search
