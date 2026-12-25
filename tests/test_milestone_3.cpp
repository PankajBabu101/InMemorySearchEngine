#include <atomic>
#include <cstdint>
#include <future>
#include <iostream>
#include <string>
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

std::string read_line(int fd, std::string& buf) {
    std::string line;
    CHECK(search::net::recv_line(fd, buf, line));
    return line;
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
    test_search_server_concurrent_tsan();
    std::cout << "All Milestone 3 InMemorySearchEngine ThreadPool & Server tests passed!" << std::endl;
    return 0;
}
