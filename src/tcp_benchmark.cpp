#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include "net.hpp"

namespace {

void print_usage(const char* prog) {
    std::cerr << "Usage: " << prog
              << " [--host <ip>] [--port <port>] [--threads <n>] [--ops <per-thread>]"
              << " [--docs <seed-count>] [--no-seed] [--mixed]\n";
}

bool parse_u16(const char* s, std::uint16_t& out) {
    char* end = nullptr;
    const unsigned long v = std::strtoul(s, &end, 10);
    if (end == s || *end != '\0' || v == 0 || v > 65535) {
        return false;
    }
    out = static_cast<std::uint16_t>(v);
    return true;
}

bool parse_size(const char* s, std::size_t& out) {
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s, &end, 10);
    if (end == s || *end != '\0' || v == 0) {
        return false;
    }
    out = static_cast<std::size_t>(v);
    return true;
}

bool read_search_response(int fd, std::string& buf) {
    std::string header;
    if (!search::net::recv_line(fd, buf, header) || header.rfind("RESULTS ", 0) != 0) {
        return false;
    }
    const std::size_t count = std::strtoull(header.c_str() + 8, nullptr, 10);
    std::string line;
    for (std::size_t i = 0; i < count; ++i) {
        if (!search::net::recv_line(fd, buf, line) || line.rfind("HIT ", 0) != 0) {
            return false;
        }
    }
    return search::net::recv_line(fd, buf, line) && line == "END_RESULTS";
}

double percentile(const std::vector<double>& sorted, double pct) {
    if (sorted.empty()) {
        return 0.0;
    }
    const std::size_t idx = std::min(
        sorted.size() - 1,
        static_cast<std::size_t>((pct / 100.0) * static_cast<double>(sorted.size() - 1) + 0.5));
    return sorted[idx];
}

void seed_corpus(const std::string& host, std::uint16_t port, std::size_t docs) {
    static const char* kGroups[] = {
        "distributed consensus replication storage engine",
        "search inverted index tokenizer ranking",
        "network tcp socket reactor threadpool",
        "memory cache eviction sharded mutex",
    };

    const int fd = search::net::connect_tcp(host, port, 10000);
    if (fd < 0) {
        throw std::runtime_error("Failed to connect for seeding");
    }
    std::string buf;
    std::string reply;
    for (std::size_t i = 0; i < docs; ++i) {
        const std::string line =
            "INDEX doc_" + std::to_string(i) + " the " + kGroups[i % 4] +
            " topic" + std::to_string(i % 40) + " sub" + std::to_string(i % 100) +
            " fast reliable query engine\n";
        if (!search::net::send_all(fd, line) || !search::net::recv_line(fd, buf, reply) ||
            reply != "OK") {
            ::close(fd);
            throw std::runtime_error("Failed seeding document " + std::to_string(i));
        }
    }
    if (search::net::send_all(fd, "QUIT\n")) {
        (void)search::net::recv_line(fd, buf, reply);
    }
    ::close(fd);
}

}  // namespace

int main(int argc, char** argv) {
    std::string host = "127.0.0.1";
    std::uint16_t port = 8080;
    std::size_t threads = 16;
    std::size_t ops_per_thread = 500;
    std::size_t seed_docs = 2000;
    bool do_seed = true;
    bool mixed = false;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto need = [&](const std::string& f) -> const char* {
            if (i + 1 >= argc) {
                std::cerr << "Missing value for " << f << "\n";
                return nullptr;
            }
            return argv[++i];
        };

        if (arg == "--host") {
            const char* v = need(arg);
            if (!v) return 1;
            host = v;
        } else if (arg == "--port") {
            const char* v = need(arg);
            if (!v || !parse_u16(v, port)) return 1;
        } else if (arg == "--threads") {
            const char* v = need(arg);
            if (!v || !parse_size(v, threads)) return 1;
        } else if (arg == "--ops") {
            const char* v = need(arg);
            if (!v || !parse_size(v, ops_per_thread)) return 1;
        } else if (arg == "--docs") {
            const char* v = need(arg);
            if (!v || !parse_size(v, seed_docs)) return 1;
        } else if (arg == "--no-seed") {
            do_seed = false;
        } else if (arg == "--mixed") {
            mixed = true;
        } else if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else {
            print_usage(argv[0]);
            return 1;
        }
    }

    try {
        if (do_seed) {
            seed_corpus(host, port, seed_docs);
        }
    } catch (const std::exception& ex) {
        std::cerr << "Error: " << ex.what() << "\n";
        return 1;
    }

    static const std::vector<std::string> kQueries = {
        "distributed consensus storage",
        "search inverted index",
        "the tcp socket reactor and threadpool",
        "sharded cache eviction mutex",
        "consensus topic3 distributed",
        "reliable query processing engine",
    };

    std::atomic<std::size_t> ready{0};
    std::atomic<bool> go{false};
    std::atomic<std::size_t> failures{0};
    std::vector<std::vector<double>> per_thread_lats(threads);
    std::vector<std::thread> workers;
    workers.reserve(threads);

    for (std::size_t tid = 0; tid < threads; ++tid) {
        workers.emplace_back([&, tid]() {
            const int fd = search::net::connect_tcp(host, port, 10000);
            if (fd < 0) {
                failures.fetch_add(1, std::memory_order_relaxed);
                ready.fetch_add(1, std::memory_order_release);
                return;
            }
            std::string buf;
            std::string reply;
            if (!search::net::send_all(fd, "PING\n") || !search::net::recv_line(fd, buf, reply) ||
                reply != "PONG") {
                ::close(fd);
                failures.fetch_add(1, std::memory_order_relaxed);
                ready.fetch_add(1, std::memory_order_release);
                return;
            }

            std::vector<double>& lats = per_thread_lats[tid];
            lats.reserve(ops_per_thread);

            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }

            for (std::size_t i = 0; i < ops_per_thread; ++i) {
                const auto t0 = std::chrono::steady_clock::now();
                bool ok = false;
                if (mixed && (tid % 4 == 3) && (i % 4 == 0)) {
                    const std::string cmd =
                        "INDEX c_dyn_" + std::to_string(tid) + "_" + std::to_string(i % 20) +
                        " distributed consensus topic" + std::to_string(i % 10) + "\n";
                    ok = search::net::send_all(fd, cmd) &&
                         search::net::recv_line(fd, buf, reply) && reply == "OK";
                } else {
                    const std::string& q = kQueries[(tid + i) % kQueries.size()];
                    ok = search::net::send_all(fd, "SEARCH 10 " + q + "\n") &&
                         read_search_response(fd, buf);
                }
                const auto t1 = std::chrono::steady_clock::now();
                if (!ok) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                    break;
                }
                lats.push_back(std::chrono::duration<double, std::milli>(t1 - t0).count());
            }

            if (search::net::send_all(fd, "QUIT\n")) {
                (void)search::net::recv_line(fd, buf, reply);
            }
            ::close(fd);
        });
    }

    while (ready.load(std::memory_order_acquire) < threads) {
        std::this_thread::yield();
    }
    const auto t_start = std::chrono::steady_clock::now();
    go.store(true, std::memory_order_release);
    for (auto& w : workers) {
        w.join();
    }
    const auto t_end = std::chrono::steady_clock::now();

    if (failures.load(std::memory_order_relaxed) > 0) {
        std::cerr << "TCP benchmark observed " << failures.load() << " worker failure(s)\n";
        return 1;
    }

    std::vector<double> merged;
    merged.reserve(threads * ops_per_thread);
    for (const auto& v : per_thread_lats) {
        merged.insert(merged.end(), v.begin(), v.end());
    }
    std::sort(merged.begin(), merged.end());

    const double elapsed_s = std::chrono::duration<double>(t_end - t_start).count();
    const double qps = static_cast<double>(merged.size()) / elapsed_s;
    const double avg_ms = std::accumulate(merged.begin(), merged.end(), 0.0) /
                          static_cast<double>(merged.size());

    std::string stats_line;
    const int stat_fd = search::net::connect_tcp(host, port, 5000);
    if (stat_fd >= 0) {
        std::string buf;
        std::string bye;
        if (search::net::send_all(stat_fd, "STATS\nQUIT\n")) {
            (void)search::net::recv_line(stat_fd, buf, stats_line);
            (void)search::net::recv_line(stat_fd, buf, bye);
        }
        ::close(stat_fd);
    }

    std::cout << std::fixed << std::setprecision(1)
              << "tcp_benchmark (" << (mixed ? "mixed" : "search")
              << ", threads=" << threads
              << ", ops=" << merged.size()
              << "): elapsed=" << std::setprecision(3) << elapsed_s << "s"
              << " throughput=" << std::setprecision(1) << qps << " ops/s"
              << " avg=" << std::setprecision(3) << avg_ms << "ms"
              << " p50=" << percentile(merged, 50.0) << "ms"
              << " p95=" << percentile(merged, 95.0) << "ms"
              << " p99=" << percentile(merged, 99.0) << "ms\n";
    if (!stats_line.empty()) {
        std::cout << "  " << stats_line << "\n";
    }
    return 0;
}
