#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace search {

/**
 * @brief Fixed-size worker pool with a bounded MPMC task queue.
 */
class ThreadPool {
public:
    ThreadPool(std::size_t num_workers, std::size_t max_queue_size)
        : num_workers_(num_workers), max_queue_size_(max_queue_size) {
        if (num_workers_ == 0 || max_queue_size_ == 0) {
            throw std::invalid_argument("ThreadPool requires num_workers > 0 and max_queue_size > 0");
        }
        workers_.reserve(num_workers_);
        try {
            for (std::size_t i = 0; i < num_workers_; ++i) {
                workers_.emplace_back([this]() { worker_loop(); });
            }
        } catch (...) {
            shutdown();
            throw;
        }
    }

    ~ThreadPool() {
        shutdown();
    }

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;
    ThreadPool(ThreadPool&&) = delete;
    ThreadPool& operator=(ThreadPool&&) = delete;

    bool try_enqueue(std::function<void()> task) {
        if (!task) {
            throw std::invalid_argument("ThreadPool task must be callable");
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopping_ || queue_.size() >= max_queue_size_) {
                return false;
            }
            queue_.push_back(std::move(task));
        }
        not_empty_.notify_one();
        return true;
    }

    bool enqueue(std::function<void()> task) {
        if (!task) {
            throw std::invalid_argument("ThreadPool task must be callable");
        }
        {
            std::unique_lock<std::mutex> lock(mutex_);
            not_full_.wait(lock, [this]() {
                return stopping_ || queue_.size() < max_queue_size_;
            });
            if (stopping_) {
                return false;
            }
            queue_.push_back(std::move(task));
        }
        not_empty_.notify_one();
        return true;
    }

    void shutdown() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        not_empty_.notify_all();
        not_full_.notify_all();

        std::lock_guard<std::mutex> join_lock(join_mutex_);
        for (std::thread& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

    std::size_t worker_count() const noexcept { return num_workers_; }
    std::size_t max_queue_size() const noexcept { return max_queue_size_; }

    std::size_t queue_size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return queue_.size();
    }

    bool is_stopping() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return stopping_;
    }

private:
    void worker_loop() {
        while (true) {
            std::function<void()> task;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                not_empty_.wait(lock, [this]() {
                    return stopping_ || !queue_.empty();
                });
                if (stopping_ && queue_.empty()) {
                    return;
                }
                task = std::move(queue_.front());
                queue_.pop_front();
            }
            not_full_.notify_one();
            task();
        }
    }

    const std::size_t num_workers_;
    const std::size_t max_queue_size_;

    mutable std::mutex mutex_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    std::deque<std::function<void()>> queue_;
    bool stopping_ = false;

    std::mutex join_mutex_;
    std::vector<std::thread> workers_;
};

}  // namespace search
