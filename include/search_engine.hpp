#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "inverted_index.hpp"
#include "lru_cache.hpp"
#include "tokenizer.hpp"

namespace search {

/**
 * @brief Cached search facade pairing InvertedIndex with a sharded, version-tagged LRUCache.
 *
 * Queries normalize via Tokenizer::canonical_query_key() so equivalent queries share cache
 * slots. Every cached entry is tagged with the index mutation version observed during search;
 * index writes bump version_, causing lazy O(1) stale eviction on subsequent reads.
 */
class SearchEngine {
public:
    using Results = std::vector<InvertedIndex::SearchResult>;
    using CacheStats = LRUCache<std::string, Results>::Stats;

    explicit SearchEngine(std::size_t cache_capacity = 1024, std::size_t cache_shards = 16)
        : cache_(cache_capacity, cache_shards) {}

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

        const std::string canonical = Tokenizer::canonical_query_key(query);
        if (canonical.empty()) {
            return {};
        }

        const std::string cache_key = canonical + "#" + std::to_string(k);
        const std::uint64_t current_version = index_.version();

        if (auto cached = cache_.get(cache_key, current_version); cached.has_value()) {
            return *cached;
        }

        InvertedIndex::VersionedResults vr = index_.search_with_version(query, k);
        if (index_.version() == vr.version) {
            cache_.put(cache_key, vr.results, vr.version);
        }
        return vr.results;
    }

    CacheStats cache_stats() const {
        return cache_.stats();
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

private:
    InvertedIndex index_;
    LRUCache<std::string, Results> cache_;
};

}  // namespace search
