#pragma once

#include <cctype>
#include <cerrno>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <iomanip>
#include <sstream>
#include <string>
#include <string_view>

#include "search_engine.hpp"

namespace search::protocol {

inline constexpr std::size_t kMaxDocIdBytes = 4096;
inline constexpr std::size_t kMaxSearchK = 10000;
inline constexpr std::size_t kMaxLineBytes = 1024 * 1024;

enum class CommandType {
    Ping,
    Index,
    Delete,
    Get,
    Search,
    Stats,
    Quit,
    Invalid
};

struct Command {
    CommandType type = CommandType::Invalid;
    std::string doc_id;
    std::string text;
    std::size_t k = 0;
    std::string error;
};

struct ExecResult {
    std::string response;
    bool close_connection = false;
};

inline bool is_valid_doc_id(std::string_view id) noexcept {
    if (id.empty() || id.size() > kMaxDocIdBytes) {
        return false;
    }
    for (unsigned char ch : id) {
        if (std::isspace(ch) != 0 || ch < 0x20 || ch == 0x7f) {
            return false;
        }
    }
    return true;
}

inline bool is_valid_text(std::string_view text) noexcept {
    for (unsigned char ch : text) {
        if (ch == '\r' || ch == '\n' || ch == '\0') {
            return false;
        }
    }
    return true;
}

inline bool is_blank(std::string_view text) noexcept {
    for (unsigned char ch : text) {
        if (std::isspace(ch) == 0) {
            return false;
        }
    }
    return true;
}

inline Command make_error(std::string msg) {
    Command cmd;
    cmd.type = CommandType::Invalid;
    cmd.error = std::move(msg);
    return cmd;
}

inline bool parse_positive_k(std::string_view token, std::size_t& out_k) {
    if (token.empty()) {
        return false;
    }
    for (unsigned char ch : token) {
        if (std::isdigit(ch) == 0) {
            return false;
        }
    }
    const std::string s(token);
    char* end = nullptr;
    errno = 0;
    const unsigned long long val = std::strtoull(s.c_str(), &end, 10);
    if (errno != 0 || end == s.c_str() || *end != '\0' || val == 0 || val > kMaxSearchK) {
        return false;
    }
    out_k = static_cast<std::size_t>(val);
    return true;
}

inline Command parse_command(std::string_view raw_line,
                             std::size_t max_line_bytes = kMaxLineBytes) {
    while (!raw_line.empty() && (raw_line.back() == '\r' || raw_line.back() == '\n')) {
        raw_line.remove_suffix(1);
    }
    if (raw_line.size() > max_line_bytes) {
        return make_error("line too long");
    }
    if (raw_line.empty()) {
        return make_error("empty command");
    }

    const std::size_t sp1 = raw_line.find(' ');
    const std::string_view verb =
        (sp1 == std::string_view::npos) ? raw_line : raw_line.substr(0, sp1);
    const std::string_view rest =
        (sp1 == std::string_view::npos) ? std::string_view{} : raw_line.substr(sp1 + 1);

    auto require_no_args = [&](CommandType type, std::string_view usage) -> Command {
        if (sp1 != std::string_view::npos) {
            return make_error("usage: " + std::string(usage));
        }
        Command cmd;
        cmd.type = type;
        return cmd;
    };

    auto require_single_id = [&](CommandType type, std::string_view usage) -> Command {
        if (sp1 == std::string_view::npos || !is_valid_doc_id(rest)) {
            return make_error("usage: " + std::string(usage));
        }
        Command cmd;
        cmd.type = type;
        cmd.doc_id = std::string(rest);
        return cmd;
    };

    if (verb == "PING") {
        return require_no_args(CommandType::Ping, "PING");
    }
    if (verb == "STATS") {
        return require_no_args(CommandType::Stats, "STATS");
    }
    if (verb == "QUIT") {
        return require_no_args(CommandType::Quit, "QUIT");
    }
    if (verb == "DELETE") {
        return require_single_id(CommandType::Delete, "DELETE <doc_id>");
    }
    if (verb == "GET") {
        return require_single_id(CommandType::Get, "GET <doc_id>");
    }
    if (verb == "INDEX") {
        if (sp1 == std::string_view::npos) {
            return make_error("usage: INDEX <doc_id> <text>");
        }
        const std::size_t sp2 = rest.find(' ');
        if (sp2 == std::string_view::npos) {
            return make_error("usage: INDEX <doc_id> <text>");
        }
        const std::string_view doc_id = rest.substr(0, sp2);
        const std::string_view text = rest.substr(sp2 + 1);
        if (!is_valid_doc_id(doc_id)) {
            return make_error("invalid doc_id");
        }
        if (!is_valid_text(text)) {
            return make_error("invalid text");
        }
        Command cmd;
        cmd.type = CommandType::Index;
        cmd.doc_id = std::string(doc_id);
        cmd.text = std::string(text);
        return cmd;
    }
    if (verb == "SEARCH") {
        if (sp1 == std::string_view::npos) {
            return make_error("usage: SEARCH <k> <query>");
        }
        const std::size_t sp2 = rest.find(' ');
        if (sp2 == std::string_view::npos) {
            return make_error("usage: SEARCH <k> <query>");
        }
        std::size_t k = 0;
        if (!parse_positive_k(rest.substr(0, sp2), k)) {
            return make_error("invalid k (must be 1..10000)");
        }
        const std::string_view query = rest.substr(sp2 + 1);
        if (query.empty() || is_blank(query) || !is_valid_text(query)) {
            return make_error("invalid query");
        }
        Command cmd;
        cmd.type = CommandType::Search;
        cmd.k = k;
        cmd.text = std::string(query);
        return cmd;
    }

    return make_error("unknown command");
}

inline ExecResult execute_command(const Command& cmd, SearchEngine& engine) {
    switch (cmd.type) {
        case CommandType::Ping:
            return {"PONG\n", false};
        case CommandType::Index:
            try {
                engine.add_document(cmd.doc_id, cmd.text);
                return {"OK\n", false};
            } catch (const std::exception& ex) {
                return {"ERR " + std::string(ex.what()) + "\n", false};
            }
        case CommandType::Delete:
            return {engine.remove_document(cmd.doc_id) ? "DELETED\n" : "NOT_FOUND\n", false};
        case CommandType::Get: {
            const auto doc = engine.get_document_text(cmd.doc_id);
            if (!doc.has_value()) {
                return {"NOT_FOUND\n", false};
            }
            return {"DOC " + *doc + "\n", false};
        }
        case CommandType::Search: {
            const auto results = engine.search(cmd.text, cmd.k);
            std::ostringstream oss;
            oss << "RESULTS " << results.size() << "\n";
            oss << std::fixed << std::setprecision(12);
            for (const auto& hit : results) {
                oss << "HIT " << hit.doc_id << ' ' << hit.score << "\n";
            }
            oss << "END_RESULTS\n";
            return {oss.str(), false};
        }
        case CommandType::Stats: {
            const auto cs = engine.cache_stats();
            std::string line = "STATS docs=" + std::to_string(engine.document_count()) +
                               " vocab=" + std::to_string(engine.vocabulary_size()) +
                               " version=" + std::to_string(engine.index_version()) +
                               " cache_size=" + std::to_string(cs.size) +
                               " cache_cap=" + std::to_string(cs.capacity) +
                               " hits=" + std::to_string(cs.hits) +
                               " misses=" + std::to_string(cs.misses) +
                               " evictions=" + std::to_string(cs.evictions) +
                               " stale=" + std::to_string(cs.stale_evictions) + "\n";
            return {std::move(line), false};
        }
        case CommandType::Quit:
            return {"BYE\n", true};
        case CommandType::Invalid:
            return {"ERR " + cmd.error + "\n", false};
    }
    return {"ERR internal\n", false};
}

}  // namespace search::protocol
