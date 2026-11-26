#include "wal.h"
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <vector>

namespace dynamolite {

namespace {

// Write the entire buffer, retrying on partial writes.
// write() is permitted to write fewer bytes than requested. Ignoring that is a
// classic source of silent corruption.
bool write_all(int fd, const uint8_t* data, size_t len) {
    size_t written = 0;
    while (written < len) {
        ssize_t n = ::write(fd, data + written, len - written);
        if (n < 0) {
            if (errno == EINTR) continue; // interrupted by a signal, retry
            return false;
        }
        written += static_cast<size_t>(n);
    }
    return true;
}

// fsync the DIRECTORY containing a file. Needed after create/rename: fsync on a
// file guarantees its *contents* are durable, but not that its *directory entry*
// is. Without this, a crash can leave you with a durable file that has no name.
bool fsync_parent_dir(const std::string& path) {
    size_t slash = path.find_last_of('/');
    std::string dir = (slash == std::string::npos) ? "." : path.substr(0, slash);
    if (dir.empty()) dir = "/";
    int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
    if (dfd < 0) return false;
    bool ok = (::fsync(dfd) == 0);
    ::close(dfd);
    return ok;
}

} // namespace

Wal::Wal(int fd, std::string path, bool sync_on_write)
    : fd_(fd), path_(std::move(path)), sync_on_write_(sync_on_write) {}

Wal::~Wal() {
    if (fd_ >= 0) {
        ::fsync(fd_);
        ::close(fd_);
    }
}

std::unique_ptr<Wal> Wal::open(const std::string& path, bool sync_on_write) {
    int fd = ::open(path.c_str(), O_RDWR | O_CREAT, 0644);
    if (fd < 0) {
        std::cerr << "wal: cannot open " << path << ": " << std::strerror(errno) << "\n";
        return nullptr;
    }
    fsync_parent_dir(path);
    return std::unique_ptr<Wal>(new Wal(fd, path, sync_on_write));
}

ReplayStats Wal::replay(const std::function<void(const Record&)>& apply) {
    ReplayStats stats;

    // Read the whole log into memory. Fine for Phase 0; a production system
    // would stream it in chunks. Worth knowing this is a deliberate shortcut.
    off_t file_size = ::lseek(fd_, 0, SEEK_END);
    if (file_size <= 0) {
        ::lseek(fd_, 0, SEEK_SET);
        replayed_ = true;
        return stats;
    }
    ::lseek(fd_, 0, SEEK_SET);

    std::vector<uint8_t> buf(static_cast<size_t>(file_size));
    size_t got = 0;
    while (got < buf.size()) {
        ssize_t n = ::read(fd_, buf.data() + got, buf.size() - got);
        if (n <= 0) break;
        got += static_cast<size_t>(n);
    }
    buf.resize(got);

    size_t offset = 0;
    while (offset < buf.size()) {
        Record rec;
        size_t consumed = 0;
        DecodeStatus st = decode(buf.data(), buf.size(), offset, rec, consumed);

        if (st == DecodeStatus::Ok) {
            apply(rec);
            stats.records_applied++;
            stats.last_seq = rec.seq;
            offset += consumed;
            continue;
        }

        // Anything other than Ok means the tail is unusable.
        //
        // Truncated   -> the process died mid-write. The client never got an ack
        //                for this operation, so dropping it is correct.
        // BadChecksum -> bytes are present but wrong. On a single node there is
        //                nothing to recover from, so we also stop here. Once we
        //                have replicas (Phase 2), this is the point where we'd
        //                instead go ask a peer for the missing suffix.
        if (st == DecodeStatus::Truncated)   stats.truncated_tail = true;
        if (st == DecodeStatus::BadChecksum) stats.found_corruption = true;
        break;
    }

    // Cut the file back to the last good record so the next append starts from
    // a clean boundary. Without this, we'd append valid records after garbage
    // and never be able to replay past it again.
    if (offset < buf.size()) {
        if (::ftruncate(fd_, static_cast<off_t>(offset)) != 0) {
            std::cerr << "wal: ftruncate failed: " << std::strerror(errno) << "\n";
        }
        ::fsync(fd_);
    }

    ::lseek(fd_, static_cast<off_t>(offset), SEEK_SET);
    size_bytes_ = offset;
    last_seq_   = stats.last_seq;
    stats.bytes_read = offset;
    replayed_ = true;
    return stats;
}

uint64_t Wal::append(Op op, const std::string& key, const std::string& value) {
    if (fd_ < 0) return 0;

    Record rec;
    rec.seq   = last_seq_ + 1;
    rec.op    = op;
    rec.key   = key;
    rec.value = value;

    std::vector<uint8_t> bytes = encode(rec);
    if (!write_all(fd_, bytes.data(), bytes.size())) {
        std::cerr << "wal: write failed: " << std::strerror(errno) << "\n";
        return 0;
    }

    // THE DURABILITY BARRIER.
    // write() only moves bytes into the kernel's page cache. Until fsync()
    // returns, the data may exist nowhere but volatile RAM. This single call is
    // the difference between "probably durable" and "durable", and it is also
    // the single biggest cost in the write path — typically 0.1-10ms depending
    // on hardware, versus microseconds for the write() itself.
    if (sync_on_write_ && ::fsync(fd_) != 0) {
        std::cerr << "wal: fsync failed: " << std::strerror(errno) << "\n";
        return 0;
    }

    last_seq_    = rec.seq;
    size_bytes_ += bytes.size();
    return rec.seq;
}

bool Wal::sync() {
    if (fd_ < 0) return false;
    return ::fsync(fd_) == 0;
}

bool Wal::replace_with(const std::vector<Record>& records) {
    const std::string tmp = path_ + ".compact.tmp";

    int tfd = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (tfd < 0) return false;

    size_t   total = 0;
    uint64_t seq   = 0;
    for (const auto& r : records) {
        Record copy = r;
        copy.seq = ++seq;              // renumber densely from 1
        auto bytes = encode(copy);
        if (!write_all(tfd, bytes.data(), bytes.size())) {
            ::close(tfd);
            ::unlink(tmp.c_str());
            return false;
        }
        total += bytes.size();
    }

    // The new file must be durable BEFORE we point the name at it. If we
    // renamed first and crashed, the name would point at a file whose contents
    // are still in the page cache — i.e. we'd have replaced a good log with a
    // possibly-empty one.
    if (::fsync(tfd) != 0) { ::close(tfd); ::unlink(tmp.c_str()); return false; }
    ::close(tfd);

    if (::rename(tmp.c_str(), path_.c_str()) != 0) {
        ::unlink(tmp.c_str());
        return false;
    }
    fsync_parent_dir(path_);

    // Re-open the now-swapped file and position at the end.
    ::close(fd_);
    fd_ = ::open(path_.c_str(), O_RDWR, 0644);
    if (fd_ < 0) return false;
    ::lseek(fd_, 0, SEEK_END);

    size_bytes_ = total;
    last_seq_   = seq;
    return true;
}

} // namespace dynamolite
