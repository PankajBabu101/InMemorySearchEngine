#pragma once

#include <algorithm>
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

namespace search {

/**
 * @brief Thread-safe in-memory inverted index supporting TF-IDF top-K search.
 *
 * Uses std::shared_mutex so concurrent searches execute in parallel under shared_lock
 * while add_document() / remove_document() mutate the document store and postings under unique_lock.
 */
class InvertedIndex {
public:
    struct Posting {
        std::string doc_id;
        std::size_t tf = 0;
    };

    struct SearchResult {
        std::string doc_id;
        double score = 0.0;
    };

    struct VersionedResults {
        std::vector<SearchResult> results;
        std::uint64_t version = 0;
    };

    InvertedIndex() = default;
    ~InvertedIndex() = default;

    InvertedIndex(const InvertedIndex&) = delete;
    InvertedIndex& operator=(const InvertedIndex&) = delete;
    InvertedIndex(InvertedIndex&&) = delete;
    InvertedIndex& operator=(InvertedIndex&&) = delete;

    /**
     * @brief Index a new document or replace an existing document with the same doc_id.
     */
    void add_document(const std::string& doc_id, std::string text) {
        if (doc_id.empty()) {
            throw std::invalid_argument("doc_id must not be empty");
        }

        std::vector<std::string> tokens = Tokenizer::tokenize(text);
        std::unordered_map<std::string, std::size_t> term_freqs;
        for (const std::string& term : tokens) {
            ++term_freqs[term];
        }

        std::unique_lock<std::shared_mutex> lock(mutex_);
        remove_document_locked(doc_id);

        for (const auto& [term, tf] : term_freqs) {
            index_[term].push_back(Posting{doc_id, tf});
        }
        documents_.emplace(doc_id, Document{doc_id, std::move(text), std::move(term_freqs)});
        version_.fetch_add(1, std::memory_order_release);
    }

    /**
     * @brief Remove a document and purge all its postings, pruning empty terms.
     * @return true if doc_id existed and was removed, false otherwise.
     */
    bool remove_document(const std::string& doc_id) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        const bool removed = remove_document_locked(doc_id);
        if (removed) {
            version_.fetch_add(1, std::memory_order_release);
        }
        return removed;
    }

    /**
     * @brief Remove all indexed documents and postings.
     */
    void clear() {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        documents_.clear();
        index_.clear();
        version_.fetch_add(1, std::memory_order_release);
    }

    std::uint64_t version() const noexcept {
        return version_.load(std::memory_order_acquire);
    }

    /**
     * @brief Rank matching documents via smooth TF-IDF and extract top-K with a min-heap,
     * returning both results and the index mutation version observed under shared_lock.
     */
    VersionedResults search_with_version(std::string_view query, std::size_t k) const {
        if (k == 0) {
            return {{}, version_.load(std::memory_order_acquire)};
        }

        const std::vector<std::string> query_terms = Tokenizer::unique_terms(query);
        if (query_terms.empty()) {
            return {{}, version_.load(std::memory_order_acquire)};
        }

        std::unordered_map<std::string, double> scores;
        std::uint64_t observed_version = 0;
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            observed_version = version_.load(std::memory_order_acquire);
            if (documents_.empty()) {
                return {{}, observed_version};
            }
            const double n = static_cast<double>(documents_.size());

            for (const std::string& term : query_terms) {
                const auto it = index_.find(term);
                if (it == index_.end() || it->second.empty()) {
                    continue;
                }
                const double df = static_cast<double>(it->second.size());
                const double idf = std::log((n + 1.0) / (df + 1.0)) + 1.0;

                for (const Posting& posting : it->second) {
                    scores[posting.doc_id] += static_cast<double>(posting.tf) * idf;
                }
            }
        }

        if (scores.empty()) {
            return {{}, observed_version};
        }

        auto is_better = [](const SearchResult& a, const SearchResult& b) {
            if (a.score != b.score) {
                return a.score > b.score;
            }
            return a.doc_id < b.doc_id;
        };

        std::priority_queue<SearchResult, std::vector<SearchResult>, decltype(is_better)> min_heap(is_better);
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
        return {std::move(results), observed_version};
    }

    /**
     * @brief Rank matching documents via smooth TF-IDF and extract top-K with a min-heap.
     *
     * Smooth IDF formula: ln((N + 1) / (df + 1)) + 1.0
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
        std::unordered_map<std::string, std::size_t> term_freqs;
    };

    bool remove_document_locked(const std::string& doc_id) {
        const auto doc_it = documents_.find(doc_id);
        if (doc_it == documents_.end()) {
            return false;
        }

        for (const auto& [term, _] : doc_it->second.term_freqs) {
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

    mutable std::shared_mutex mutex_;
    std::atomic<std::uint64_t> version_{0};
    std::unordered_map<std::string, Document> documents_;
    std::unordered_map<std::string, std::vector<Posting>> index_;
};

}  // namespace search
