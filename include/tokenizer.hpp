#pragma once

#include <algorithm>
#include <array>
#include <cctype>
#include <string>
#include <string_view>
#include <vector>

namespace search {

/**
 * @brief Text normalization, stop-word filtering, and canonical query key utilities.
 */
class Tokenizer {
public:
    static bool is_stop_word(std::string_view token) noexcept {
        static constexpr std::array<std::string_view, 33> kStopWords = {
            "a",   "an",  "and",  "are",   "as",   "at",    "be",   "but", "by",
            "for", "from","has",  "have",  "he",   "in",    "is",   "it",  "its",
            "of",  "on",  "or",   "she",   "that", "the",   "their","there","they",
            "this","to",  "was",  "were",  "will", "with"
        };
        return std::binary_search(kStopWords.begin(), kStopWords.end(), token);
    }

    /**
     * @brief Lowercase text, split on non-alphanumeric chars, and drop English stop words.
     *
     * Preserves term multiplicity and appearance order for term-frequency counting.
     */
    static std::vector<std::string> tokenize(std::string_view text) {
        std::vector<std::string> tokens;
        std::string current;

        auto flush_token = [&]() {
            if (!current.empty()) {
                if (!is_stop_word(current)) {
                    tokens.push_back(std::move(current));
                }
                current.clear();
            }
        };

        for (unsigned char ch : text) {
            if (std::isalnum(ch) != 0) {
                current.push_back(static_cast<char>(std::tolower(ch)));
            } else {
                flush_token();
            }
        }
        flush_token();
        return tokens;
    }

    /**
     * @brief Return sorted, deduplicated normalized query terms.
     */
    static std::vector<std::string> unique_terms(std::string_view query) {
        std::vector<std::string> terms = tokenize(query);
        std::sort(terms.begin(), terms.end());
        terms.erase(std::unique(terms.begin(), terms.end()), terms.end());
        return terms;
    }

    /**
     * @brief Build a canonical sorted, deduplicated, space-delimited query key.
     */
    static std::string canonical_query_key(std::string_view query) {
        return join_canonical(unique_terms(query));
    }

    static std::string canonical_query_key(std::vector<std::string> terms) {
        std::sort(terms.begin(), terms.end());
        terms.erase(std::unique(terms.begin(), terms.end()), terms.end());
        return join_canonical(terms);
    }

private:
    static std::string join_canonical(const std::vector<std::string>& sorted_unique) {
        std::string out;
        for (std::size_t i = 0; i < sorted_unique.size(); ++i) {
            if (i > 0) {
                out.push_back(' ');
            }
            out += sorted_unique[i];
        }
        return out;
    }
};

}  // namespace search
