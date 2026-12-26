#pragma once

#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace search {

namespace wal_detail {

constexpr std::array<std::uint32_t, 256> make_crc32_table() noexcept {
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t c = i;
        for (int j = 0; j < 8; ++j) {
            c = (c & 1u) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        }
        table[i] = c;
    }
    return table;
}

inline constexpr std::array<std::uint32_t, 256> kCrc32Table = make_crc32_table();

}  // namespace wal_detail

/**
 * @brief POSIX append-only Write-Ahead Log with CRC32 frames and atomic snapshot compaction.
 *
 * Binary record format (little-endian):
 *   [payload_len: uint32][crc32: uint32][op: uint8 (1=INDEX, 2=DELETE)][doc_id_len: uint32][doc_id][text_len: uint32][text]
 */
class WAL {
public:
    enum class Op : std::uint8_t {
        Index = 1,
        Del = 2,
    };

    struct Config {
        std::filesystem::path dir;
        std::size_t compact_threshold_bytes = 4 * 1024 * 1024;
        bool fsync_enabled = true;
    };

    struct ReplayStats {
        std::size_t snapshot_records = 0;
        std::size_t log_records = 0;
        std::size_t valid_log_bytes = 0;
        std::size_t truncated_tail_bytes = 0;
    };

    static constexpr std::size_t kHeaderBytes = 8;
    static constexpr std::uint32_t kMinPayloadBytes = 1 + 4 + 1 + 4;
    static constexpr std::uint32_t kMaxPayloadBytes = 64u * 1024u * 1024u;

    static std::uint32_t crc32(const std::uint8_t* data, std::size_t len) noexcept {
        std::uint32_t crc = 0xFFFFFFFFu;
        for (std::size_t i = 0; i < len; ++i) {
            crc = wal_detail::kCrc32Table[(crc ^ data[i]) & 0xFFu] ^ (crc >> 8);
        }
        return crc ^ 0xFFFFFFFFu;
    }

    explicit WAL(Config cfg)
        : dir_(std::move(cfg.dir)),
          snapshot_path_(dir_ / "wal.snapshot"),
          log_path_(dir_ / "wal.log"),
          compact_threshold_bytes_(cfg.compact_threshold_bytes),
          fsync_enabled_(cfg.fsync_enabled) {
        if (dir_.empty()) {
            throw std::invalid_argument("WAL directory must not be empty");
        }
        std::filesystem::create_directories(dir_);

        // Clean any leftover interrupted temp files from an earlier crash before rename.
        std::error_code ec;
        std::filesystem::remove(dir_ / "wal.snapshot.tmp", ec);
        std::filesystem::remove(dir_ / "wal.log.tmp", ec);

        fd_ = ::open(log_path_.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
        if (fd_ < 0) {
            throw std::runtime_error("Failed to open WAL log '" + log_path_.string() +
                                     "': " + std::strerror(errno));
        }

        struct stat st{};
        if (::fstat(fd_, &st) != 0) {
            const int saved = errno;
            ::close(fd_);
            fd_ = -1;
            throw std::runtime_error("fstat failed on WAL '" + log_path_.string() +
                                     "': " + std::strerror(saved));
        }
        write_offset_ = ::lseek(fd_, 0, SEEK_END);
        if (write_offset_ < 0) {
            write_offset_ = st.st_size;
        }
        if (fsync_enabled_) {
            fsync_directory(dir_);
        }
    }

    ~WAL() {
        close();
    }

    WAL(const WAL&) = delete;
    WAL& operator=(const WAL&) = delete;
    WAL(WAL&&) = delete;
    WAL& operator=(WAL&&) = delete;

    ReplayStats replay(const std::function<void(Op, std::string, std::string)>& on_record) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (fd_ < 0) {
            throw std::runtime_error("WAL is closed");
        }

        ReplayStats stats;
        if (std::filesystem::exists(snapshot_path_)) {
            const int snap_fd = ::open(snapshot_path_.c_str(), O_RDONLY | O_CLOEXEC);
            if (snap_fd < 0) {
                throw std::runtime_error("Failed to open WAL snapshot '" + snapshot_path_.string() +
                                         "': " + std::strerror(errno));
            }
            try {
                const auto snap_res = replay_fd(snap_fd, /*truncate_torn=*/false, on_record);
                stats.snapshot_records = snap_res.records;
            } catch (...) {
                ::close(snap_fd);
                throw;
            }
            ::close(snap_fd);
        }

        const auto log_res = replay_fd(fd_, /*truncate_torn=*/true, on_record);
        stats.log_records = log_res.records;
        stats.valid_log_bytes = log_res.valid_bytes;
        stats.truncated_tail_bytes = log_res.truncated_tail_bytes;
        write_offset_ = static_cast<off_t>(log_res.valid_bytes);
        return stats;
    }

    void append_index(std::string_view doc_id, std::string_view text) {
        append_record(Op::Index, doc_id, text);
    }

    void append_del(std::string_view doc_id) {
        append_record(Op::Del, doc_id, std::string_view{});
    }

    bool should_compact() const noexcept {
        if (compact_threshold_bytes_ == 0) {
            return false;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        return write_offset_ >= static_cast<off_t>(compact_threshold_bytes_);
    }

    /**
     * @brief Atomically write a full CRC32 snapshot and rotate wal.log to empty.
     */
    void compact(const std::vector<std::pair<std::string, std::string>>& docs) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (fd_ < 0) {
            throw std::runtime_error("WAL is closed");
        }

        const std::filesystem::path snap_tmp = dir_ / "wal.snapshot.tmp";
        const std::filesystem::path log_tmp = dir_ / "wal.log.tmp";

        const int snap_fd = ::open(snap_tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (snap_fd < 0) {
            throw std::runtime_error("Failed creating snapshot temp file: " +
                                     std::string(std::strerror(errno)));
        }

        std::string batch;
        batch.reserve(64 * 1024);
        for (const auto& [doc_id, text] : docs) {
            append_encoded_frame(batch, Op::Index, doc_id, text);
            if (batch.size() >= 64 * 1024) {
                if (!write_all(snap_fd, reinterpret_cast<const std::uint8_t*>(batch.data()), batch.size())) {
                    const int saved = errno;
                    ::close(snap_fd);
                    ::unlink(snap_tmp.c_str());
                    throw std::runtime_error("Failed writing WAL snapshot: " +
                                             std::string(std::strerror(saved)));
                }
                batch.clear();
            }
        }
        if (!batch.empty() &&
            !write_all(snap_fd, reinterpret_cast<const std::uint8_t*>(batch.data()), batch.size())) {
            const int saved = errno;
            ::close(snap_fd);
            ::unlink(snap_tmp.c_str());
            throw std::runtime_error("Failed writing final WAL snapshot block: " +
                                     std::string(std::strerror(saved)));
        }
        if (fsync_enabled_ && !fsync_fd(snap_fd)) {
            const int saved = errno;
            ::close(snap_fd);
            ::unlink(snap_tmp.c_str());
            throw std::runtime_error("fsync failed on WAL snapshot: " +
                                     std::string(std::strerror(saved)));
        }
        if (::close(snap_fd) != 0) {
            const int saved = errno;
            ::unlink(snap_tmp.c_str());
            throw std::runtime_error("close failed on WAL snapshot: " +
                                     std::string(std::strerror(saved)));
        }
        if (::rename(snap_tmp.c_str(), snapshot_path_.c_str()) != 0) {
            const int saved = errno;
            ::unlink(snap_tmp.c_str());
            throw std::runtime_error("rename failed for WAL snapshot: " +
                                     std::string(std::strerror(saved)));
        }
        if (fsync_enabled_) {
            fsync_directory(dir_);
        }

        const int new_log_fd =
            ::open(log_tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (new_log_fd < 0) {
            throw std::runtime_error("Failed opening empty temp WAL log: " +
                                     std::string(std::strerror(errno)));
        }
        if (fsync_enabled_ && !fsync_fd(new_log_fd)) {
            const int saved = errno;
            ::close(new_log_fd);
            ::unlink(log_tmp.c_str());
            throw std::runtime_error("fsync failed on rotated WAL log: " +
                                     std::string(std::strerror(saved)));
        }
        if (::rename(log_tmp.c_str(), log_path_.c_str()) != 0) {
            const int saved = errno;
            ::close(new_log_fd);
            ::unlink(log_tmp.c_str());
            throw std::runtime_error("rename failed for rotated WAL log: " +
                                     std::string(std::strerror(saved)));
        }
        if (fsync_enabled_) {
            fsync_directory(dir_);
        }

        ::close(fd_);
        fd_ = new_log_fd;
        write_offset_ = 0;
        ++compactions_;
    }

    std::size_t compactions() const noexcept {
        std::lock_guard<std::mutex> lock(mutex_);
        return compactions_;
    }

    std::size_t log_bytes() const noexcept {
        std::lock_guard<std::mutex> lock(mutex_);
        return static_cast<std::size_t>(write_offset_);
    }

    void close() noexcept {
        std::lock_guard<std::mutex> lock(mutex_);
        if (fd_ >= 0) {
            if (fsync_enabled_) {
                fsync_fd(fd_);
            }
            ::close(fd_);
            fd_ = -1;
        }
    }

private:
    struct FileReplayResult {
        std::size_t records = 0;
        std::size_t valid_bytes = 0;
        std::size_t truncated_tail_bytes = 0;
    };

    static void write_u32_le(std::uint8_t* dst, std::uint32_t v) noexcept {
        dst[0] = static_cast<std::uint8_t>(v & 0xFFu);
        dst[1] = static_cast<std::uint8_t>((v >> 8) & 0xFFu);
        dst[2] = static_cast<std::uint8_t>((v >> 16) & 0xFFu);
        dst[3] = static_cast<std::uint8_t>((v >> 24) & 0xFFu);
    }

    static std::uint32_t read_u32_le(const std::uint8_t* src) noexcept {
        return static_cast<std::uint32_t>(src[0]) |
               (static_cast<std::uint32_t>(src[1]) << 8) |
               (static_cast<std::uint32_t>(src[2]) << 16) |
               (static_cast<std::uint32_t>(src[3]) << 24);
    }

    static void append_encoded_frame(std::string& out,
                                     Op op,
                                     std::string_view doc_id,
                                     std::string_view text) {
        if (doc_id.empty()) {
            throw std::invalid_argument("WAL doc_id must not be empty");
        }
        const std::uint64_t payload_u64 = 1ull + 4ull + doc_id.size() + 4ull + text.size();
        if (payload_u64 > kMaxPayloadBytes) {
            throw std::invalid_argument("WAL record exceeds maximum payload size");
        }
        const std::uint32_t payload_len = static_cast<std::uint32_t>(payload_u64);
        const std::size_t old_size = out.size();
        out.resize(old_size + kHeaderBytes + payload_len);

        auto* base = reinterpret_cast<std::uint8_t*>(out.data() + old_size);
        std::uint8_t* payload = base + kHeaderBytes;
        payload[0] = static_cast<std::uint8_t>(op);
        write_u32_le(payload + 1, static_cast<std::uint32_t>(doc_id.size()));
        std::memcpy(payload + 5, doc_id.data(), doc_id.size());
        write_u32_le(payload + 5 + doc_id.size(), static_cast<std::uint32_t>(text.size()));
        if (!text.empty()) {
            std::memcpy(payload + 9 + doc_id.size(), text.data(), text.size());
        }

        const std::uint32_t checksum = crc32(payload, payload_len);
        write_u32_le(base, payload_len);
        write_u32_le(base + 4, checksum);
    }

    static ssize_t pread_exact(int fd, std::uint8_t* dst, std::size_t len, off_t offset) noexcept {
        std::size_t total = 0;
        while (total < len) {
            const ssize_t n =
                ::pread(fd, dst + total, len - total, offset + static_cast<off_t>(total));
            if (n > 0) {
                total += static_cast<std::size_t>(n);
                continue;
            }
            if (n == 0) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        return static_cast<ssize_t>(total);
    }

    static bool write_all(int fd, const std::uint8_t* src, std::size_t len) noexcept {
        std::size_t total = 0;
        while (total < len) {
            const ssize_t n = ::write(fd, src + total, len - total);
            if (n > 0) {
                total += static_cast<std::size_t>(n);
                continue;
            }
            if (n < 0 && errno == EINTR) {
                continue;
            }
            return false;
        }
        return true;
    }

    static bool fsync_fd(int fd) noexcept {
        while (::fsync(fd) != 0) {
            if (errno != EINTR) {
                return false;
            }
        }
        return true;
    }

    static void fsync_directory(const std::filesystem::path& dir) noexcept {
        const int dir_fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (dir_fd >= 0) {
            fsync_fd(dir_fd);
            ::close(dir_fd);
        }
    }

    FileReplayResult replay_fd(int target_fd,
                               bool truncate_torn,
                               const std::function<void(Op, std::string, std::string)>& on_record) {
        struct stat st{};
        if (::fstat(target_fd, &st) != 0) {
            throw std::runtime_error("fstat failed during WAL replay: " +
                                     std::string(std::strerror(errno)));
        }

        FileReplayResult out;
        off_t offset = 0;
        bool truncated = false;

        while (true) {
            std::uint8_t hdr[kHeaderBytes];
            const ssize_t hdr_read = pread_exact(target_fd, hdr, kHeaderBytes, offset);
            if (hdr_read == 0) {
                break;
            }
            if (hdr_read < 0) {
                throw std::runtime_error("pread header failed during WAL replay: " +
                                         std::string(std::strerror(errno)));
            }
            if (static_cast<std::size_t>(hdr_read) < kHeaderBytes) {
                truncated = true;
                break;
            }

            const std::uint32_t payload_len = read_u32_le(hdr);
            const std::uint32_t expected_crc = read_u32_le(hdr + 4);
            if (payload_len < kMinPayloadBytes || payload_len > kMaxPayloadBytes) {
                truncated = true;
                break;
            }

            std::vector<std::uint8_t> payload(payload_len);
            const ssize_t body_read = pread_exact(
                target_fd, payload.data(), payload_len, offset + static_cast<off_t>(kHeaderBytes));
            if (body_read < 0) {
                throw std::runtime_error("pread payload failed during WAL replay: " +
                                         std::string(std::strerror(errno)));
            }
            if (static_cast<std::uint32_t>(body_read) < payload_len) {
                truncated = true;
                break;
            }
            if (crc32(payload.data(), payload.size()) != expected_crc) {
                truncated = true;
                break;
            }

            const std::uint8_t op_raw = payload[0];
            if (op_raw != static_cast<std::uint8_t>(Op::Index) &&
                op_raw != static_cast<std::uint8_t>(Op::Del)) {
                truncated = true;
                break;
            }
            const Op op = static_cast<Op>(op_raw);

            const std::uint32_t id_len = read_u32_le(payload.data() + 1);
            if (id_len == 0 || static_cast<std::uint64_t>(id_len) + 9u > payload_len) {
                truncated = true;
                break;
            }
            const std::uint32_t text_len = read_u32_le(payload.data() + 5 + id_len);
            if (static_cast<std::uint64_t>(id_len) + 9u + text_len != payload_len) {
                truncated = true;
                break;
            }
            if (op == Op::Del && text_len != 0) {
                truncated = true;
                break;
            }

            std::string doc_id(reinterpret_cast<const char*>(payload.data() + 5), id_len);
            std::string text(reinterpret_cast<const char*>(payload.data() + 9 + id_len), text_len);
            on_record(op, std::move(doc_id), std::move(text));

            offset += static_cast<off_t>(kHeaderBytes + payload_len);
            ++out.records;
        }

        const off_t file_size = st.st_size;
        if (truncate_torn && (truncated || file_size != offset)) {
            if (file_size > offset) {
                out.truncated_tail_bytes = static_cast<std::size_t>(file_size - offset);
            }
            if (::ftruncate(target_fd, offset) != 0) {
                throw std::runtime_error("ftruncate failed on WAL: " +
                                         std::string(std::strerror(errno)));
            }
            if (fsync_enabled_ && !fsync_fd(target_fd)) {
                throw std::runtime_error("fsync after WAL truncate failed: " +
                                         std::string(std::strerror(errno)));
            }
            if (::lseek(target_fd, offset, SEEK_SET) < 0) {
                throw std::runtime_error("lseek failed on WAL: " + std::string(std::strerror(errno)));
            }
        }

        out.valid_bytes = static_cast<std::size_t>(offset);
        return out;
    }

    void append_record(Op op, std::string_view doc_id, std::string_view text) {
        std::string frame;
        append_encoded_frame(frame, op, doc_id, text);

        std::lock_guard<std::mutex> lock(mutex_);
        if (fd_ < 0) {
            throw std::runtime_error("WAL is closed");
        }

        const off_t prev_offset = write_offset_;
        if (!write_all(fd_, reinterpret_cast<const std::uint8_t*>(frame.data()), frame.size())) {
            const int saved = errno;
            if (::ftruncate(fd_, prev_offset) == 0) {
                ::lseek(fd_, prev_offset, SEEK_SET);
            }
            throw std::runtime_error("write failed on WAL: " + std::string(std::strerror(saved)));
        }

        if (fsync_enabled_ && !fsync_fd(fd_)) {
            const int saved = errno;
            if (::ftruncate(fd_, prev_offset) == 0) {
                ::lseek(fd_, prev_offset, SEEK_SET);
            }
            throw std::runtime_error("fsync failed on WAL: " + std::string(std::strerror(saved)));
        }

        write_offset_ += static_cast<off_t>(frame.size());
    }

    const std::filesystem::path dir_;
    const std::filesystem::path snapshot_path_;
    const std::filesystem::path log_path_;
    const std::size_t compact_threshold_bytes_;
    const bool fsync_enabled_;

    mutable std::mutex mutex_;
    int fd_ = -1;
    off_t write_offset_ = 0;
    std::size_t compactions_ = 0;
};

}  // namespace search
