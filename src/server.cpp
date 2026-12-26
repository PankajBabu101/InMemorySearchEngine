#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <unistd.h>

#include "net.hpp"
#include "search_engine.hpp"
#include "server.hpp"

namespace {

int g_sig_write_fd = -1;

void signal_handler(int /*signum*/) {
    if (g_sig_write_fd >= 0) {
        const char byte = 1;
        const ssize_t ignored = ::write(g_sig_write_fd, &byte, 1);
        (void)ignored;
    }
}

void print_usage(const char* prog) {
    std::cerr << "Usage: " << prog
              << " [--host <ip>] [--port <port>] [--threads <n>] [--queue-size <n>]"
              << " [--cache-capacity <n>] [--cache-shards <n>] [--max-line-bytes <n>]"
              << " [--wal-dir <dir>] [--wal-compact-bytes <n>] [--no-fsync]\n";
}

bool parse_size_arg(const char* arg, std::size_t& out, bool allow_zero = false) {
    char* end = nullptr;
    errno = 0;
    const unsigned long long val = std::strtoull(arg, &end, 10);
    if (errno != 0 || end == arg || *end != '\0' || (!allow_zero && val == 0)) {
        return false;
    }
    out = static_cast<std::size_t>(val);
    return true;
}

bool parse_port_arg(const char* arg, std::uint16_t& out) {
    char* end = nullptr;
    errno = 0;
    const unsigned long val = std::strtoul(arg, &end, 10);
    if (errno != 0 || end == arg || *end != '\0' || val > 65535) {
        return false;
    }
    out = static_cast<std::uint16_t>(val);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    search::SearchServer::Config cfg;
    search::SearchEngine::Config engine_cfg;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto need_value = [&](const std::string& flag) -> const char* {
            if (i + 1 >= argc) {
                std::cerr << "Missing value for " << flag << "\n";
                return nullptr;
            }
            return argv[++i];
        };

        if (arg == "--host") {
            const char* val = need_value(arg);
            if (!val) return 1;
            cfg.host = val;
        } else if (arg == "--port") {
            const char* val = need_value(arg);
            if (!val || !parse_port_arg(val, cfg.port)) {
                std::cerr << "Invalid --port\n";
                return 1;
            }
        } else if (arg == "--threads") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, cfg.num_workers)) {
                std::cerr << "Invalid --threads\n";
                return 1;
            }
        } else if (arg == "--queue-size") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, cfg.max_queue_size)) {
                std::cerr << "Invalid --queue-size\n";
                return 1;
            }
        } else if (arg == "--cache-capacity") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, engine_cfg.cache_capacity, /*allow_zero=*/true)) {
                std::cerr << "Invalid --cache-capacity\n";
                return 1;
            }
        } else if (arg == "--cache-shards") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, engine_cfg.cache_shards)) {
                std::cerr << "Invalid --cache-shards\n";
                return 1;
            }
        } else if (arg == "--max-line-bytes") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, cfg.max_line_bytes)) {
                std::cerr << "Invalid --max-line-bytes\n";
                return 1;
            }
        } else if (arg == "--wal-dir") {
            const char* val = need_value(arg);
            if (!val || std::string_view(val).empty()) {
                std::cerr << "Invalid --wal-dir\n";
                return 1;
            }
            engine_cfg.wal_dir = val;
        } else if (arg == "--wal-compact-bytes") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, engine_cfg.wal_compact_bytes, /*allow_zero=*/true)) {
                std::cerr << "Invalid --wal-compact-bytes\n";
                return 1;
            }
        } else if (arg == "--no-fsync") {
            engine_cfg.wal_fsync = false;
        } else if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else {
            std::cerr << "Unknown argument: " << arg << "\n";
            print_usage(argv[0]);
            return 1;
        }
    }

    std::signal(SIGPIPE, SIG_IGN);

    int sig_pipe[2]{-1, -1};
    if (!search::net::create_pipe_nonblocking(sig_pipe)) {
        std::cerr << "Failed to initialize signal pipe\n";
        return 1;
    }
    g_sig_write_fd = sig_pipe[1];

    struct sigaction sa{};
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    ::sigaction(SIGINT, &sa, nullptr);
    ::sigaction(SIGTERM, &sa, nullptr);

    try {
        search::SearchEngine engine(engine_cfg);
        if (!engine_cfg.wal_dir.empty()) {
            const auto stats = engine.recover_from_wal();
            std::cout << "wal recovered dir=" << engine_cfg.wal_dir
                      << " snapshot_records=" << stats.snapshot_records
                      << " log_records=" << stats.log_records
                      << " truncated_tail_bytes=" << stats.truncated_tail_bytes
                      << " docs=" << engine.document_count()
                      << " vocab=" << engine.vocabulary_size() << std::endl;
        }
        search::SearchServer server(engine, cfg);
        std::cout << "search_server listening on " << cfg.host << ":" << server.bound_port()
                  << " (threads=" << cfg.num_workers
                  << ", queue_size=" << cfg.max_queue_size
                  << ", cache_cap=" << engine_cfg.cache_capacity
                  << ", cache_shards=" << engine_cfg.cache_shards
                  << ", wal=" << (engine_cfg.wal_dir.empty() ? "off" : engine_cfg.wal_dir)
                  << ")" << std::endl;
        server.run(sig_pipe[0]);
        std::cout << "search_server shutdown complete" << std::endl;
    } catch (const std::exception& ex) {
        std::cerr << "Fatal error: " << ex.what() << "\n";
        ::close(sig_pipe[0]);
        ::close(sig_pipe[1]);
        return 1;
    }

    ::close(sig_pipe[0]);
    ::close(sig_pipe[1]);
    return 0;
}
