#pragma once

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <unistd.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "net.hpp"
#include "protocol.hpp"
#include "search_engine.hpp"
#include "thread_pool.hpp"

namespace search {

/**
 * @brief Non-blocking PollLoop reactor dispatching CPU work to a bounded ThreadPool
 *        and draining per-connection outbound buffers asynchronously via POLLOUT.
 */
class SearchServer {
public:
    using LineHandler = std::function<protocol::ExecResult(std::string_view)>;

    struct Config {
        std::string host = "0.0.0.0";
        std::uint16_t port = 8080;
        std::size_t num_workers = 8;
        std::size_t max_queue_size = 1024;
        std::size_t max_line_bytes = protocol::kMaxLineBytes;
    };

    SearchServer(LineHandler handler, Config cfg)
        : handler_(std::move(handler)),
          cfg_(std::move(cfg)),
          pool_(cfg_.num_workers, cfg_.max_queue_size) {
        if (!handler_) {
            throw std::invalid_argument("SearchServer requires a valid line handler");
        }
        if (cfg_.max_line_bytes == 0) {
            throw std::invalid_argument("SearchServer max_line_bytes must be > 0");
        }
        if (!net::create_pipe_nonblocking(wake_pipe_)) {
            throw std::runtime_error("Failed to create server wakeup pipe");
        }
        listen_fd_ = net::create_listen_socket(cfg_.host, cfg_.port);
        if (listen_fd_ < 0) {
            close_fd(wake_pipe_[0]);
            close_fd(wake_pipe_[1]);
            throw std::runtime_error("Failed to bind/listen on " + cfg_.host + ":" +
                                     std::to_string(cfg_.port));
        }
        bound_port_ = net::get_bound_port(listen_fd_);
    }

    SearchServer(SearchEngine& engine, Config cfg)
        : SearchServer(
              [&engine, max_line = cfg.max_line_bytes](std::string_view line) {
                  return protocol::execute_command(protocol::parse_command(line, max_line), engine);
              },
              std::move(cfg)) {}

    ~SearchServer() {
        request_stop();
        pool_.shutdown();
        cleanup_fds();
    }

    SearchServer(const SearchServer&) = delete;
    SearchServer& operator=(const SearchServer&) = delete;
    SearchServer(SearchServer&&) = delete;
    SearchServer& operator=(SearchServer&&) = delete;

    std::uint16_t bound_port() const noexcept {
        return bound_port_;
    }

    void request_stop() noexcept {
        std::lock_guard<std::mutex> lock(wake_mutex_);
        stop_requested_.store(true, std::memory_order_release);
        net::notify_pipe(wake_pipe_[1]);
    }

    void run(int signal_stop_fd = -1) {
        net::PollLoop poller;
        while (!stop_requested_.load(std::memory_order_acquire)) {
            poller.clear();
            poller.reserve(3 + conns_.size());

            const std::size_t wake_idx = poller.add(wake_pipe_[0], POLLIN);

            std::size_t sig_idx = static_cast<std::size_t>(-1);
            if (signal_stop_fd >= 0) {
                sig_idx = poller.add(signal_stop_fd, POLLIN);
            }

            const std::size_t listen_idx = poller.add(listen_fd_, POLLIN);

            struct WatchedConn {
                int fd;
                std::size_t pfd_idx;
            };
            std::vector<WatchedConn> watched;
            watched.reserve(conns_.size());
            for (const auto& [fd, conn] : conns_) {
                short events = 0;
                if (!conn->in_flight && !conn->close_after_flush && !conn->peer_eof) {
                    events |= POLLIN;
                }
                if (conn->has_pending_write()) {
                    events |= POLLOUT;
                }
                if (events != 0) {
                    watched.push_back({fd, poller.add(fd, events)});
                }
            }

            const int rc = poller.wait(-1);
            if (rc < 0) {
                if (errno == EINTR) {
                    continue;
                }
                break;
            }

            if (sig_idx != static_cast<std::size_t>(-1) &&
                (poller.revents(sig_idx) & POLLIN) != 0) {
                net::drain_pipe(signal_stop_fd);
                stop_requested_.store(true, std::memory_order_release);
                break;
            }

            if ((poller.revents(wake_idx) & POLLIN) != 0) {
                net::drain_pipe(wake_pipe_[0]);
                reclaim_completed();
            }

            if (stop_requested_.load(std::memory_order_acquire)) {
                break;
            }

            if ((poller.revents(listen_idx) & POLLIN) != 0) {
                accept_pending();
            }

            for (const WatchedConn& wc : watched) {
                const short revents = poller.revents(wc.pfd_idx);
                if (revents != 0) {
                    handle_client_event(wc.fd, revents);
                }
            }
        }

        pool_.shutdown();
        cleanup_fds();
    }

private:
    struct Conn {
        int fd = -1;
        std::string read_buf;
        std::string write_buf;
        std::size_t write_offset = 0;
        bool in_flight = false;
        bool peer_eof = false;
        bool close_after_flush = false;

        bool has_pending_write() const noexcept {
            return write_offset < write_buf.size();
        }
    };

    struct CompletedItem {
        int fd;
        std::string response;
        bool close_connection;
    };

    static void close_fd(int& fd) noexcept {
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
    }

    static std::size_t line_payload_len(const std::string& buf, std::size_t nl) noexcept {
        return (nl > 0 && buf[nl - 1] == '\r') ? (nl - 1) : nl;
    }

    void close_conn(int fd) {
        const auto it = conns_.find(fd);
        if (it != conns_.end()) {
            ::close(fd);
            conns_.erase(it);
        }
    }

    void cleanup_fds() noexcept {
        for (const auto& [fd, conn] : conns_) {
            ::close(fd);
        }
        conns_.clear();
        close_fd(listen_fd_);
        {
            std::lock_guard<std::mutex> lock(wake_mutex_);
            close_fd(wake_pipe_[1]);
        }
        close_fd(wake_pipe_[0]);
    }

    bool flush_write(Conn& conn) noexcept {
        while (conn.write_offset < conn.write_buf.size()) {
            const std::size_t remaining = conn.write_buf.size() - conn.write_offset;
            const ssize_t n = ::send(conn.fd,
                                     conn.write_buf.data() + conn.write_offset,
                                     remaining,
                                     net::kSendFlags);
            if (n > 0) {
                conn.write_offset += static_cast<std::size_t>(n);
                continue;
            }
            if (n < 0 && errno == EINTR) {
                continue;
            }
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                break;
            }
            return false;
        }

        if (conn.write_offset == conn.write_buf.size()) {
            conn.write_buf.clear();
            conn.write_offset = 0;
        } else if (conn.write_offset >= 65536) {
            conn.write_buf.erase(0, conn.write_offset);
            conn.write_offset = 0;
        }
        return true;
    }

    void queue_reply_and_flush(Conn& conn, std::string_view msg, bool close_after) {
        const int fd = conn.fd;
        conn.write_buf.append(msg);
        if (close_after) {
            conn.close_after_flush = true;
        }
        if (!flush_write(conn) || (conn.close_after_flush && !conn.has_pending_write())) {
            close_conn(fd);
        }
    }

    void accept_pending() {
        while (true) {
            const int client_fd = ::accept(listen_fd_, nullptr, nullptr);
            if (client_fd < 0) {
                if (errno == EINTR) {
                    continue;
                }
                break;
            }
            if (!net::set_nonblocking(client_fd) || !net::set_cloexec(client_fd)) {
                ::close(client_fd);
                continue;
            }
            net::set_tcp_nodelay(client_fd);

            auto conn = std::make_unique<Conn>();
            conn->fd = client_fd;
            conns_.emplace(client_fd, std::move(conn));
        }
    }

    void handle_client_event(int fd, short revents) {
        const auto it = conns_.find(fd);
        if (it == conns_.end()) {
            return;
        }
        Conn& conn = *it->second;

        if ((revents & (POLLERR | POLLNVAL)) != 0) {
            close_conn(fd);
            return;
        }

        if ((revents & POLLOUT) != 0) {
            if (!flush_write(conn)) {
                close_conn(fd);
                return;
            }
            if (conn.close_after_flush && !conn.has_pending_write()) {
                close_conn(fd);
                return;
            }
        }

        if ((revents & (POLLIN | POLLHUP)) != 0) {
            if (!conn.in_flight && !conn.close_after_flush && !conn.peer_eof) {
                char buf[8192];
                while (true) {
                    const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
                    if (n > 0) {
                        conn.read_buf.append(buf, static_cast<std::size_t>(n));
                        const std::size_t nl = conn.read_buf.find('\n');
                        const std::size_t cur_line_len =
                            (nl == std::string::npos) ? conn.read_buf.size()
                                                      : line_payload_len(conn.read_buf, nl);
                        const std::size_t max_buf_bytes =
                            (cfg_.max_line_bytes <= (SIZE_MAX / 4)) ? (cfg_.max_line_bytes * 4)
                                                                    : SIZE_MAX;
                        if (cur_line_len > cfg_.max_line_bytes ||
                            conn.read_buf.size() > max_buf_bytes) {
                            queue_reply_and_flush(conn, "ERR line too long\n", /*close_after=*/true);
                            return;
                        }
                        continue;
                    }
                    if (n == 0) {
                        conn.peer_eof = true;
                        break;
                    }
                    if (errno == EINTR) {
                        continue;
                    }
                    if (errno == EAGAIN || errno == EWOULDBLOCK) {
                        break;
                    }
                    close_conn(fd);
                    return;
                }
            } else if ((revents & POLLHUP) != 0 && conn.has_pending_write()) {
                if (!flush_write(conn)) {
                    close_conn(fd);
                    return;
                }
            }
        }

        if (!conn.in_flight && !conn.has_pending_write() && !conn.close_after_flush) {
            if (!dispatch_next_line(conn)) {
                if (conn.close_after_flush && conn.has_pending_write()) {
                    return;
                }
                close_conn(fd);
            }
        }
    }

    bool dispatch_next_line(Conn& conn) {
        if (conn.in_flight || conn.has_pending_write() || conn.close_after_flush) {
            return true;
        }

        const std::size_t nl = conn.read_buf.find('\n');
        if (nl == std::string::npos) {
            return !conn.peer_eof;
        }

        if (line_payload_len(conn.read_buf, nl) > cfg_.max_line_bytes) {
            conn.write_buf += "ERR line too long\n";
            conn.close_after_flush = true;
            return flush_write(conn) && conn.has_pending_write();
        }

        std::string line = conn.read_buf.substr(0, nl);
        conn.read_buf.erase(0, nl + 1);
        conn.in_flight = true;

        const int fd = conn.fd;
        const bool accepted = pool_.try_enqueue([this, fd, line = std::move(line)]() {
            protocol::ExecResult result = handler_(line);
            {
                std::lock_guard<std::mutex> lock(completed_mutex_);
                completed_.push_back({fd, std::move(result.response), result.close_connection});
            }
            net::notify_pipe(wake_pipe_[1]);
        });

        if (!accepted) {
            conn.in_flight = false;
            conn.write_buf += "ERR BUSY\n";
            return flush_write(conn);
        }
        return true;
    }

    void reclaim_completed() {
        std::vector<CompletedItem> done;
        {
            std::lock_guard<std::mutex> lock(completed_mutex_);
            done.swap(completed_);
        }

        for (CompletedItem& item : done) {
            const auto it = conns_.find(item.fd);
            if (it == conns_.end()) {
                continue;
            }
            Conn& conn = *it->second;
            conn.in_flight = false;
            conn.write_buf.append(item.response);
            if (item.close_connection) {
                conn.close_after_flush = true;
            }
            if (!flush_write(conn)) {
                close_conn(item.fd);
                continue;
            }
            if (conn.close_after_flush && !conn.has_pending_write()) {
                close_conn(item.fd);
                continue;
            }
            if (!conn.has_pending_write() && !dispatch_next_line(conn)) {
                if (conn.close_after_flush && conn.has_pending_write()) {
                    continue;
                }
                close_conn(item.fd);
            }
        }
    }

    LineHandler handler_;
    Config cfg_;
    ThreadPool pool_;

    int listen_fd_ = -1;
    int wake_pipe_[2]{-1, -1};
    std::mutex wake_mutex_;
    std::uint16_t bound_port_ = 0;
    std::atomic<bool> stop_requested_{false};

    std::unordered_map<int, std::unique_ptr<Conn>> conns_;

    std::mutex completed_mutex_;
    std::vector<CompletedItem> completed_;
};

}  // namespace search
