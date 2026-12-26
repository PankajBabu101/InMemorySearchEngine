#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "inverted_index.hpp"
#include "lru_cache.hpp"
#include "tokenizer.hpp"
#include "wal.hpp"

namespace search {

/**
 * @brief Cached search facade pairing InvertedIndex with a sharded, term-epoch-tagged LRUCache.
 *
 * Queries normalize once via Tokenizer::unique_terms() and join_canonical() so equivalent
 * queries share cache slots. Every cached entry carries the hashed per-term epoch signature
 * observed under InvertedIndex's shared_lock, so writes to unrelated terms never invalidate
 * healthy cached queries.
 */
class SearchEngine {
public:
    using Results = std::vector<InvertedIndex::SearchResult>;
    using CacheStats = LRUCache<std::string, Results>::Stats;
    using TermEpochs = LRUCache<std::string, Results>::TermEpochs;

    struct Config {
        std::size_t cache_capacity = 1024;
        std::size_t cache_shards = 16;
        std::string wal_dir;
        std::size_t wal_compact_bytes = 4 * 1024 * 1024;
        bool wal_fsync = true;
    };

    explicit SearchEngine(std::size_t cache_capacity = 1024, std::size_t cache_shards = 16)
        : index_(nullptr), cache_(cache_capacity, cache_shards) {}

    explicit SearchEngine(Config cfg)
        : wal_(cfg.wal_dir.empty()
                   ? nullptr
                   : std::make_unique<WAL>(
                         WAL::Config{cfg.wal_dir, cfg.wal_compact_bytes, cfg.wal_fsync})),
          index_(wal_.get()),
          cache_(cfg.cache_capacity, cfg.cache_shards) {}

    SearchEngine(const SearchEngine&) = delete;
    SearchEngine& operator=(const SearchEngine&) = delete;

    void add_document(const std::string& doc_id, std::string text) {
        index_.add_document(doc_id, std::move(text));
    }

    bool remove_document(const std::string& doc_id) {
        return index_.remove_document(doc_id);
    }

    void clear() {
        index_.clear();
        cache_.clear();
    }

    Results search(std::string_view query, std::size_t k) {
        if (k == 0) {
            return {};
        }

        const std::vector<std::string> terms = Tokenizer::unique_terms(query);
        if (terms.empty()) {
            return {};
        }

        const std::string cache_key = Tokenizer::join_canonical(terms) + "#" + std::to_string(k);
        auto is_fresh = [this](const TermEpochs& epochs) noexcept {
            return index_.term_epochs_match(epochs);
        };

        if (auto cached = cache_.get_if_fresh(cache_key, is_fresh); cached.has_value()) {
            return *cached;
        }

        InvertedIndex::VersionedResults vr = index_.search_with_epochs(terms, k);
        if (index_.term_epochs_match(vr.term_epochs)) {
            cache_.put_versioned(
                cache_key, vr.results, vr.version, std::move(vr.term_epochs), is_fresh);
        }
        return vr.results;
    }

    CacheStats cache_stats() const {
        return cache_.stats();
    }

    double avg_doc_len() const {
        return index_.avg_doc_len();
    }

    std::optional<std::size_t> doc_length(const std::string& doc_id) const {
        return index_.doc_length(doc_id);
    }

    std::size_t document_count() const {
        return index_.document_count();
    }

    std::size_t vocabulary_size() const {
        return index_.vocabulary_size();
    }

    std::size_t document_frequency(std::string_view term) const {
        return index_.document_frequency(term);
    }

    bool contains(const std::string& doc_id) const {
        return index_.contains(doc_id);
    }

    std::optional<std::string> get_document_text(const std::string& doc_id) const {
        return index_.get_document_text(doc_id);
    }

    std::uint64_t index_version() const noexcept {
        return index_.version();
    }

    WAL::ReplayStats recover_from_wal() {
        cache_.clear();
        return index_.recover_from_wal();
    }

    std::size_t wal_compactions() const noexcept {
        return wal_ ? wal_->compactions() : 0;
    }

    std::size_t wal_log_bytes() const noexcept {
        return wal_ ? wal_->log_bytes() : 0;
    }

private:
    std::unique_ptr<WAL> wal_;
    InvertedIndex index_;
    LRUCache<std::string, Results> cache_;
};

}  // namespace search
