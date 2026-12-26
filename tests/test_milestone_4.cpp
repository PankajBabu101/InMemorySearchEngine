#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <iostream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "net.hpp"
#include "search_engine.hpp"
#include "server.hpp"

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            const std::string msg = std::string("CHECK FAILED at ") + __FILE__ + \
                                    ":" + std::to_string(__LINE__) + ": " +      \
                                    #cond + "\n";                                \
            std::cerr << msg << std::flush;                                      \
            std::exit(1);                                                        \
        }                                                                        \
    } while (false)

namespace {

bool approx_equal(double a, double b, double eps = 1e-12) {
    return std::abs(a - b) <= eps;
}

std::string read_line(int fd, std::string& buf) {
    std::string line;
    CHECK(search::net::recv_line(fd, buf, line));
    return line;
}

void test_stalled_client_tiny_rcvbuf_isolation() {
    search::SearchEngine engine(64, 4);
    const std::string long_prefix(180, 'x');
    for (int i = 0; i < 2000; ++i) {
        engine.add_document(long_prefix + "_" + std::to_string(i), "payload consensus signal");
    }

    // Small 2-worker pool guarantees healthy traffic would starve if workers blocked on send().
    search::SearchServer::Config cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 0;
    cfg.num_workers = 2;
    cfg.max_queue_size = 128;

    search::SearchServer server(engine, cfg);
    const std::uint16_t port = server.bound_port();
    CHECK(port > 0);
    std::thread srv_thread([&]() { server.run(); });

    // Open 4 slow/stalled clients with tiny SO_RCVBUF and request massive (~440 KB) responses
    // without draining them, forcing server outbound buffers into EAGAIN / POLLOUT backlog.
    std::vector<int> stalled_fds;
    for (int i = 0; i < 4; ++i) {
        const int fd = search::net::connect_tcp("127.0.0.1", port, 5000);
        CHECK(fd >= 0);
        int tiny_rcv = 1024;
        ::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &tiny_rcv, sizeof(tiny_rcv));
        CHECK(search::net::send_all(fd, "SEARCH 2000 payload\n"));
        stalled_fds.push_back(fd);
    }

    // Give stalled requests a brief window to start draining into zero-window buffers.
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    // Healthy client must maintain low tail latency while stalled clients sit connected.
    const int healthy_fd = search::net::connect_tcp("127.0.0.1", port, 5000);
    CHECK(healthy_fd >= 0);
    std::string buf;
    double max_ms = 0.0;
    std::vector<double> lats_ms;
    lats_ms.reserve(200);

    for (int i = 0; i < 200; ++i) {
        const auto t0 = std::chrono::steady_clock::now();
        CHECK(search::net::send_all(healthy_fd, "SEARCH 5 consensus\n"));
        CHECK(read_line(healthy_fd, buf) == "RESULTS 5");
        for (int r = 0; r < 5; ++r) {
            CHECK(read_line(healthy_fd, buf).rfind("HIT ", 0) == 0);
        }
        CHECK(read_line(healthy_fd, buf) == "END_RESULTS");
        const auto t1 = std::chrono::steady_clock::now();
        const double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
        lats_ms.push_back(ms);
        max_ms = std::max(max_ms, ms);
    }

    CHECK(search::net::send_all(healthy_fd, "QUIT\n"));
    CHECK(read_line(healthy_fd, buf) == "BYE");
    ::close(healthy_fd);

    std::sort(lats_ms.begin(), lats_ms.end());
    const double p99_ms = lats_ms[static_cast<std::size_t>(0.99 * static_cast<double>(lats_ms.size() - 1))];
    // Under blocking worker sends with 4 stalled >2-worker clients, healthy latency would stall >500ms+;
    // with POLLOUT reactor writes, healthy p99 stays sub-millisecond/few milliseconds.
    CHECK(p99_ms < 50.0);

    for (int fd : stalled_fds) {
        ::close(fd);
    }
    server.request_stop();
    srv_thread.join();

    std::cout << "[PASS] test_stalled_client_tiny_rcvbuf_isolation (healthy p99=" << p99_ms
              << "ms, max=" << max_ms << "ms)\n";
}

void test_wal_replay_compaction_and_torn_tail() {
    const std::filesystem::path wal_dir =
        std::filesystem::temp_directory_path() /
        ("search_engine_wal_test_" + std::to_string(static_cast<unsigned long>(::getpid())));
    std::error_code ec;
    std::filesystem::remove_all(wal_dir, ec);

    std::size_t expected_docs = 0;
    std::size_t expected_vocab = 0;
    double expected_avg_dl = 0.0;
    std::vector<std::string> all_ids;
    std::vector<std::optional<std::string>> expected_texts;
    std::vector<search::InvertedIndex::SearchResult> expected_q1;
    std::vector<search::InvertedIndex::SearchResult> expected_q2;

    {
        search::SearchEngine::Config cfg;
        cfg.cache_capacity = 64;
        cfg.cache_shards = 4;
        cfg.wal_dir = wal_dir.string();
        cfg.wal_compact_bytes = 1536;  // Small threshold forces multiple snapshot+log rotations.
        cfg.wal_fsync = true;

        search::SearchEngine engine(cfg);
        CHECK(engine.recover_from_wal().log_records == 0);

        for (int i = 0; i < 80; ++i) {
            const std::string id = "d_" + std::to_string(i);
            all_ids.push_back(id);
            engine.add_document(id, "distributed search topic" + std::to_string(i % 7) +
                                        " payload" + std::to_string(i));
        }
        CHECK(engine.wal_compactions() >= 2);

        // Mutations after compactions ensure both snapshot and live wal.log tail contain data.
        for (int i = 0; i < 10; ++i) {
            engine.add_document("d_" + std::to_string(i), "updated bm25 concise consensus");
        }
        for (int i = 65; i < 80; ++i) {
            CHECK(engine.remove_document("d_" + std::to_string(i)));
        }

        expected_docs = engine.document_count();
        expected_vocab = engine.vocabulary_size();
        expected_avg_dl = engine.avg_doc_len();
        expected_texts.reserve(all_ids.size());
        for (const std::string& id : all_ids) {
            expected_texts.push_back(engine.get_document_text(id));
        }
        expected_q1 = engine.search("updated bm25 consensus", 10);
        expected_q2 = engine.search("distributed topic3", 10);
        CHECK(expected_docs == 65);
        CHECK(!expected_q1.empty());
        CHECK(!expected_q2.empty());
    }

    // Simulate SIGKILL torn tail by appending invalid truncated record bytes to wal.log.
    const std::filesystem::path log_file = wal_dir / "wal.log";
    const int tail_fd = ::open(log_file.c_str(), O_WRONLY | O_APPEND);
    CHECK(tail_fd >= 0);
    const std::string torn_junk = "TORN_TAIL_CORRUPT_BYTES";
    CHECK(::write(tail_fd, torn_junk.data(), torn_junk.size()) ==
          static_cast<ssize_t>(torn_junk.size()));
    ::close(tail_fd);

    // Restart from disk and verify exact state reconstruction + torn-tail truncation.
    {
        search::SearchEngine::Config cfg;
        cfg.cache_capacity = 64;
        cfg.cache_shards = 4;
        cfg.wal_dir = wal_dir.string();
        cfg.wal_compact_bytes = 1536;
        cfg.wal_fsync = true;

        search::SearchEngine recovered(cfg);
        const auto replay = recovered.recover_from_wal();
        CHECK(replay.truncated_tail_bytes == torn_junk.size());
        CHECK(replay.snapshot_records > 0);
        CHECK(recovered.document_count() == expected_docs);
        CHECK(recovered.vocabulary_size() == expected_vocab);
        CHECK(approx_equal(recovered.avg_doc_len(), expected_avg_dl));

        for (std::size_t i = 0; i < all_ids.size(); ++i) {
            CHECK(recovered.get_document_text(all_ids[i]) == expected_texts[i]);
        }

        const auto actual_q1 = recovered.search("updated bm25 consensus", 10);
        const auto actual_q2 = recovered.search("distributed topic3", 10);
        CHECK(actual_q1.size() == expected_q1.size());
        CHECK(actual_q2.size() == expected_q2.size());
        for (std::size_t i = 0; i < actual_q1.size(); ++i) {
            CHECK(actual_q1[i].doc_id == expected_q1[i].doc_id);
            CHECK(approx_equal(actual_q1[i].score, expected_q1[i].score));
        }
        for (std::size_t i = 0; i < actual_q2.size(); ++i) {
            CHECK(actual_q2[i].doc_id == expected_q2[i].doc_id);
            CHECK(approx_equal(actual_q2[i].score, expected_q2[i].score));
        }

        // Post-recovery mutations continue appending cleanly.
        recovered.add_document("post_recovery", "fresh durable entry");
        CHECK(recovered.search("fresh durable entry", 5).size() == 1);
    }

    std::filesystem::remove_all(wal_dir, ec);
    std::cout << "[PASS] test_wal_replay_compaction_and_torn_tail\n";
}

}  // namespace

int main() {
    test_stalled_client_tiny_rcvbuf_isolation();
    test_wal_replay_compaction_and_torn_tail();
    std::cout << "All Milestone 4 InMemorySearchEngine POLLOUT & WAL tests passed!" << std::endl;
    return 0;
}
