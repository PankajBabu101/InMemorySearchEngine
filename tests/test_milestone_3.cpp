#include <atomic>
#include <cstdint>
#include <future>
#include <iostream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "net.hpp"
#include "protocol.hpp"
#include "search_engine.hpp"
#include "server.hpp"
#include "thread_pool.hpp"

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

void test_thread_pool_bounded_and_drain() {
    search::ThreadPool pool(2, 3);
    std::promise<void> gate;
    std::shared_future<void> f = gate.get_future().share();
    std::atomic<int> active{0};
    std::atomic<int> completed{0};

    for (int i = 0; i < 2; ++i) {
        CHECK(pool.try_enqueue([&]() {
            active.fetch_add(1, std::memory_order_relaxed);
            f.wait();
            completed.fetch_add(1, std::memory_order_relaxed);
        }));
    }
    while (active.load(std::memory_order_relaxed) < 2) {
        std::this_thread::yield();
    }

    for (int i = 0; i < 3; ++i) {
        CHECK(pool.try_enqueue([&]() {
            completed.fetch_add(1, std::memory_order_relaxed);
        }));
    }
    CHECK(pool.queue_size() == 3);
    CHECK(!pool.try_enqueue([&]() {}));

    gate.set_value();
    pool.shutdown();
    CHECK(completed.load(std::memory_order_relaxed) == 5);
    CHECK(!pool.enqueue([]() {}));
}

void test_protocol_parsing_and_execution() {
    search::SearchEngine engine(16, 4);

    auto run = [&](std::string_view line) {
        return search::protocol::execute_command(search::protocol::parse_command(line), engine);
    };

    CHECK(run("PING").response == "PONG\n");
    CHECK(run("INDEX d1 distributed consensus engine").response == "OK\n");
    CHECK(run("INDEX d2 distributed search cache").response == "OK\n");
    CHECK(run("GET d1").response == "DOC distributed consensus engine\n");
    CHECK(run("GET missing").response == "NOT_FOUND\n");

    const auto s_res = run("SEARCH 2 distributed consensus");
    CHECK(s_res.response.rfind("RESULTS 2\nHIT d1 ", 0) == 0);
    CHECK(s_res.response.find("END_RESULTS\n") != std::string::npos);

    CHECK(run("STATS").response.rfind("STATS docs=2 ", 0) == 0);
    CHECK(run("DELETE d1").response == "DELETED\n");
    CHECK(run("DELETE d1").response == "NOT_FOUND\n");

    CHECK(run("SEARCH 0 foo").response.rfind("ERR ", 0) == 0);
    CHECK(run("INDEX onlyid").response.rfind("ERR ", 0) == 0);
    CHECK(run("NOPE").response.rfind("ERR ", 0) == 0);

    const auto q = run("QUIT");
    CHECK(q.response == "BYE\n" && q.close_connection);
}

void test_protocol_edge_cases() {
    search::SearchEngine engine(16, 4);
    auto run = [&](std::string_view line) {
        return search::protocol::execute_command(search::protocol::parse_command(line), engine);
    };

    // Malformed, non-positive, overflowing, and oversized k values
    CHECK(run("SEARCH").response.rfind("ERR ", 0) == 0);
    CHECK(run("SEARCH 5").response.rfind("ERR ", 0) == 0);
    CHECK(run("SEARCH 0 consensus").response.rfind("ERR ", 0) == 0);
    CHECK(run("SEARCH -3 consensus").response.rfind("ERR ", 0) == 0);
    CHECK(run("SEARCH 5abc consensus").response.rfind("ERR ", 0) == 0);
    CHECK(run("SEARCH 10001 consensus").response.rfind("ERR ", 0) == 0);
    CHECK(run("SEARCH 9999999999999999999999 consensus").response.rfind("ERR ", 0) == 0);

    // Trailing args on zero-arg commands & whitespace-only SEARCH queries
    CHECK(run("PING extra").response.rfind("ERR ", 0) == 0);
    CHECK(run("STATS extra").response.rfind("ERR ", 0) == 0);
    CHECK(run("QUIT extra").response.rfind("ERR ", 0) == 0);
    CHECK(run("SEARCH 5 ").response.rfind("ERR ", 0) == 0);
    CHECK(run("SEARCH 5    \t ").response.rfind("ERR ", 0) == 0);

    // Oversized command line rejected cleanly at protocol parser boundary
    const std::string oversized(search::protocol::kMaxLineBytes + 1, 'x');
    CHECK(run(oversized).response == "ERR line too long\n");

    // Repeated INDEX overwrites must replace old postings without duplicating entries
    CHECK(run("INDEX d1 alpha beta alpha").response == "OK\n");
    CHECK(run("INDEX d1 alpha gamma").response == "OK\n");
    CHECK(run("SEARCH 5 beta").response == "RESULTS 0\nEND_RESULTS\n");
    const auto alpha_res = run("SEARCH 5 alpha");
    CHECK(alpha_res.response.rfind("RESULTS 1\nHIT d1 ", 0) == 0);
    CHECK(run("STATS").response.rfind("STATS docs=1 vocab=2 ", 0) == 0);

    // Overwriting with stop-words removes all old postings cleanly
    CHECK(run("INDEX d1 the and of").response == "OK\n");
    CHECK(run("SEARCH 5 alpha").response == "RESULTS 0\nEND_RESULTS\n");
    CHECK(run("GET d1").response == "DOC the and of\n");
    CHECK(run("STATS").response.rfind("STATS docs=1 vocab=0 ", 0) == 0);

    // All-stopword and punctuation-only SEARCH queries succeed with 0 hits
    CHECK(run("SEARCH 5 the and of in").response == "RESULTS 0\nEND_RESULTS\n");
    CHECK(run("SEARCH 5 !!! ??? ---").response == "RESULTS 0\nEND_RESULTS\n");
}

std::string read_line(int fd, std::string& buf) {
    std::string line;
    CHECK(search::net::recv_line(fd, buf, line));
    return line;
}

void test_server_oversized_line_and_abrupt_disconnect() {
    search::SearchEngine engine(32, 4);
    engine.add_document("seed_0", "distributed consensus search index");

    search::SearchServer::Config cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 0;
    cfg.num_workers = 4;
    cfg.max_queue_size = 64;
    cfg.max_line_bytes = 64;

    search::SearchServer server(engine, cfg);
    const std::uint16_t port = server.bound_port();
    CHECK(port > 0);
    std::thread srv_thread([&]() { server.run(); });

    // 1. Valid line under max_line_bytes succeeds; oversized line without newline is rejected.
    {
        const int fd = search::net::connect_tcp("127.0.0.1", port);
        CHECK(fd >= 0);
        std::string buf;
        CHECK(search::net::send_all(fd, "PING\n"));
        CHECK(read_line(fd, buf) == "PONG");

        const std::string too_long(80, 'a');
        CHECK(search::net::send_all(fd, too_long));
        CHECK(read_line(fd, buf) == "ERR line too long");
        std::string ignored;
        CHECK(!search::net::recv_line(fd, buf, ignored));
        ::close(fd);
    }

    // 2. Oversized complete line with newline is rejected cleanly.
    {
        const int fd = search::net::connect_tcp("127.0.0.1", port);
        CHECK(fd >= 0);
        std::string buf;
        const std::string too_long = "PING " + std::string(80, 'b') + "\n";
        CHECK(search::net::send_all(fd, too_long));
        CHECK(read_line(fd, buf) == "ERR line too long");
        ::close(fd);
    }

    // 3. Partial line without newline + abrupt disconnect must not index partial doc or crash.
    {
        const int fd = search::net::connect_tcp("127.0.0.1", port);
        CHECK(fd >= 0);
        CHECK(search::net::send_all(fd, "INDEX orphan_doc ghost"));
        ::close(fd);
    }

    // 4. Abrupt disconnect immediately after sending SEARCH exercises MSG_NOSIGNAL send path.
    for (int i = 0; i < 16; ++i) {
        const int fd = search::net::connect_tcp("127.0.0.1", port);
        CHECK(fd >= 0);
        CHECK(search::net::send_all(fd, "SEARCH 5 distributed consensus\n"));
        ::shutdown(fd, SHUT_RDWR);
        ::close(fd);
    }

    // Verify server survived all boundary & drop scenarios and orphan_doc was never indexed.
    {
        const int fd = search::net::connect_tcp("127.0.0.1", port);
        CHECK(fd >= 0);
        std::string buf;
        CHECK(search::net::send_all(fd, "GET orphan_doc\nPING\nQUIT\n"));
        CHECK(read_line(fd, buf) == "NOT_FOUND");
        CHECK(read_line(fd, buf) == "PONG");
        CHECK(read_line(fd, buf) == "BYE");
        ::close(fd);
    }

    server.request_stop();
    srv_thread.join();
}

void test_search_server_concurrent_tsan() {
    search::SearchEngine engine(32, 4);
    for (int i = 0; i < 8; ++i) {
        engine.add_document("seed_" + std::to_string(i), "distributed consensus search index");
    }

    search::SearchServer::Config cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 0;
    cfg.num_workers = 4;
    cfg.max_queue_size = 256;

    search::SearchServer server(engine, cfg);
    const std::uint16_t port = server.bound_port();
    CHECK(port > 0);
    std::thread srv_thread([&]() { server.run(); });

    constexpr int kClients = 16;
    std::vector<std::thread> clients;
    for (int c = 0; c < kClients; ++c) {
        clients.emplace_back([&, c]() {
            const int fd = search::net::connect_tcp("127.0.0.1", port);
            CHECK(fd >= 0);
            std::string buf;

            CHECK(search::net::send_all(fd, "PING\n"));
            CHECK(read_line(fd, buf) == "PONG");

            for (int i = 0; i < 20; ++i) {
                const std::string doc_id = "c" + std::to_string(c) + "_d" + std::to_string(i);
                const std::string uniq = "uniqtok" + std::to_string(c) + "x" + std::to_string(i);

                CHECK(search::net::send_all(fd, "INDEX " + doc_id + " distributed " + uniq + "\n"));
                CHECK(read_line(fd, buf) == "OK");

                CHECK(search::net::send_all(fd, "GET " + doc_id + "\n"));
                CHECK(read_line(fd, buf) == "DOC distributed " + uniq);

                CHECK(search::net::send_all(fd, "SEARCH 5 " + uniq + "\n"));
                CHECK(read_line(fd, buf) == "RESULTS 1");
                CHECK(read_line(fd, buf).rfind("HIT " + doc_id + " ", 0) == 0);
                CHECK(read_line(fd, buf) == "END_RESULTS");

                CHECK(search::net::send_all(fd, "SEARCH 3 distributed consensus\n"));
                const std::string hdr = read_line(fd, buf);
                CHECK(hdr.rfind("RESULTS ", 0) == 0);
                const int cnt = std::stoi(hdr.substr(8));
                for (int r = 0; r < cnt; ++r) {
                    CHECK(read_line(fd, buf).rfind("HIT ", 0) == 0);
                }
                CHECK(read_line(fd, buf) == "END_RESULTS");

                CHECK(search::net::send_all(fd, "DELETE " + doc_id + "\n"));
                CHECK(read_line(fd, buf) == "DELETED");
            }

            CHECK(search::net::send_all(fd, "STATS\nQUIT\n"));
            CHECK(read_line(fd, buf).rfind("STATS ", 0) == 0);
            CHECK(read_line(fd, buf) == "BYE");
            ::close(fd);
        });
    }

    for (auto& t : clients) {
        t.join();
    }

    server.request_stop();
    srv_thread.join();

    CHECK(engine.document_count() == 8);
}

}  // namespace

int main() {
    test_thread_pool_bounded_and_drain();
    test_protocol_parsing_and_execution();
    test_protocol_edge_cases();
    test_server_oversized_line_and_abrupt_disconnect();
    test_search_server_concurrent_tsan();
    std::cout << "All Milestone 3 InMemorySearchEngine ThreadPool & Server tests passed!" << std::endl;
    return 0;
}
