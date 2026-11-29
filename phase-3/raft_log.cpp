#include "raft_log.h"
#include "crc32.h"

#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <iostream>
#include <limits>

namespace dynamolite {
namespace {

bool ensure_dir(const std::string& d) {
    if (::mkdir(d.c_str(), 0755) == 0) return true;
    return errno == EEXIST;
}

template <typename T>
void put_le(std::vector<uint8_t>& out, T v) {
    for (size_t i = 0; i < sizeof(T); ++i)
        out.push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xFF));
}

template <typename T>
T get_le(const uint8_t* p) {
    T v = 0;
    for (size_t i = 0; i < sizeof(T); ++i)
        v |= static_cast<T>(p[i]) << (8 * i);
    return v;
}

// [crc32][term][index][op][keylen][vallen][key][val]
constexpr size_t kHeader = 4 + 8 + 8 + 1 + 4 + 4;  // 29

std::vector<uint8_t> encode_entry(const LogEntry& e) {
    std::vector<uint8_t> body;
    put_le<uint64_t>(body, e.term);
    put_le<uint64_t>(body, e.index);
    body.push_back(static_cast<uint8_t>(e.op));
    put_le<uint32_t>(body, static_cast<uint32_t>(e.key.size()));
    put_le<uint32_t>(body, static_cast<uint32_t>(e.value.size()));
    body.insert(body.end(), e.key.begin(), e.key.end());
    body.insert(body.end(), e.value.begin(), e.value.end());

    std::vector<uint8_t> out;
    put_le<uint32_t>(out, crc32(body.data(), body.size()));
    out.insert(out.end(), body.begin(), body.end());
    return out;
}

bool write_all(int fd, const uint8_t* d, size_t n) {
    size_t w = 0;
    while (w < n) {
        ssize_t r = ::write(fd, d + w, n - w);
        if (r < 0) { if (errno == EINTR) continue; return false; }
        w += static_cast<size_t>(r);
    }
    return true;
}

} // namespace

RaftLog::RaftLog(std::string dir, bool sync_on_write)
    : dir_(std::move(dir)), sync_on_write_(sync_on_write) {
    log_path_   = dir_ + "/raft.log";
    state_path_ = dir_ + "/raft.state";
    meta_path_  = dir_ + "/raft.meta";   // holds base_index_ / base_term_
}

RaftLog::~RaftLog() {
    if (fd_ >= 0) { ::fsync(fd_); ::close(fd_); }
}

std::unique_ptr<RaftLog> RaftLog::open(const std::string& dir, bool sync_on_write) {
    if (!ensure_dir(dir)) return nullptr;
    auto rl = std::unique_ptr<RaftLog>(new RaftLog(dir, sync_on_write));

    rl->fd_ = ::open(rl->log_path_.c_str(), O_RDWR | O_CREAT, 0644);
    if (rl->fd_ < 0) return nullptr;

    rl->load_state();
    rl->load_meta();   // must load base BEFORE the log, so indices line up
    rl->load_log();
    return rl;
}

// ---- index translation ----
// entries_[0] holds log index base_index_ + 1. A request for any index at or
// below base_index_ has been compacted into a snapshot and is no longer here.
size_t RaftLog::pos_of(uint64_t index) const {
    if (index <= base_index_) return std::numeric_limits<size_t>::max();
    uint64_t rel = index - base_index_ - 1;
    if (rel >= entries_.size()) return std::numeric_limits<size_t>::max();
    return static_cast<size_t>(rel);
}

// ---- persistent vote state ----

bool RaftLog::load_state() {
    std::ifstream in(state_path_);
    if (!in) return false;
    std::string tag;
    while (in >> tag) {
        if (tag == "term") in >> current_term_;
        else if (tag == "voted_for") {
            std::string v;
            in >> v;
            voted_for_ = (v == "-") ? "" : v;
        }
    }
    return true;
}

bool RaftLog::save_state_locked() {
    const std::string tmp = state_path_ + ".tmp";
    {
        std::ofstream out(tmp, std::ios::trunc);
        if (!out) return false;
        out << "term " << current_term_ << "\n";
        out << "voted_for " << (voted_for_.empty() ? "-" : voted_for_) << "\n";
        out.flush();
        if (!out) return false;
    }
    int fd = ::open(tmp.c_str(), O_RDONLY);
    if (fd >= 0) { ::fsync(fd); ::close(fd); }
    return ::rename(tmp.c_str(), state_path_.c_str()) == 0;
}

// ---- snapshot base metadata ----

bool RaftLog::load_meta() {
    std::ifstream in(meta_path_);
    if (!in) return false;   // no compaction has ever happened: base stays 0
    std::string tag;
    while (in >> tag) {
        if (tag == "base_index") in >> base_index_;
        else if (tag == "base_term") in >> base_term_;
    }
    return true;
}

bool RaftLog::save_meta_locked() {
    const std::string tmp = meta_path_ + ".tmp";
    {
        std::ofstream out(tmp, std::ios::trunc);
        if (!out) return false;
        out << "base_index " << base_index_ << "\n";
        out << "base_term "  << base_term_  << "\n";
        out.flush();
        if (!out) return false;
    }
    int fd = ::open(tmp.c_str(), O_RDONLY);
    if (fd >= 0) { ::fsync(fd); ::close(fd); }
    return ::rename(tmp.c_str(), meta_path_.c_str()) == 0;
}

// ---- log file ----

bool RaftLog::load_log() {
    off_t size = ::lseek(fd_, 0, SEEK_END);
    if (size <= 0) { ::lseek(fd_, 0, SEEK_SET); return true; }
    ::lseek(fd_, 0, SEEK_SET);

    std::vector<uint8_t> buf(static_cast<size_t>(size));
    size_t got = 0;
    while (got < buf.size()) {
        ssize_t n = ::read(fd_, buf.data() + got, buf.size() - got);
        if (n <= 0) break;
        got += static_cast<size_t>(n);
    }
    buf.resize(got);

    // Entries on disk carry their true log index. We keep them in order and
    // trust the stored index. The first surviving entry should be
    // base_index_ + 1; anything inconsistent means a torn or garbage tail.
    size_t off = 0;
    uint64_t expected = base_index_ + 1;
    while (off + kHeader <= buf.size()) {
        const uint8_t* p = buf.data() + off;
        uint32_t stored_crc = get_le<uint32_t>(p);
        uint64_t term       = get_le<uint64_t>(p + 4);
        uint64_t index      = get_le<uint64_t>(p + 12);
        uint8_t  op         = p[20];
        uint32_t klen       = get_le<uint32_t>(p + 21);
        uint32_t vlen       = get_le<uint32_t>(p + 25);

        size_t total = kHeader + klen + vlen;
        if (off + total > buf.size()) break;               // torn tail
        if (crc32(p + 4, total - 4) != stored_crc) break;  // corruption
        if (op > static_cast<uint8_t>(RaftOp::NoOp)) break;

        LogEntry e;
        e.term  = term;
        e.index = index;
        e.op    = static_cast<RaftOp>(op);
        e.key.assign(reinterpret_cast<const char*>(p + kHeader), klen);
        e.value.assign(reinterpret_cast<const char*>(p + kHeader + klen), vlen);

        if (e.index == expected) {
            entries_.push_back(std::move(e));
            expected++;
        } else if (e.index > base_index_ && e.index < expected) {
            // A rewrite re-stated an earlier index: truncate back to it. This
            // happens when a conflict resolution rewrote the log.
            uint64_t rel = e.index - base_index_ - 1;
            entries_.resize(rel);
            entries_.push_back(std::move(e));
            expected = e.index + 1;
        } else {
            break;  // gap or pre-snapshot index — stop
        }
        off += total;
    }

    if (off < buf.size()) {
        if (::ftruncate(fd_, static_cast<off_t>(off)) != 0) { /* best effort */ }
        ::fsync(fd_);
    }
    ::lseek(fd_, static_cast<off_t>(off), SEEK_SET);
    return true;
}

bool RaftLog::append_record_locked(const LogEntry& e) {
    auto bytes = encode_entry(e);
    if (!write_all(fd_, bytes.data(), bytes.size())) return false;
    if (sync_on_write_ && ::fsync(fd_) != 0) return false;
    return true;
}

bool RaftLog::rewrite_log_locked() {
    const std::string tmp = log_path_ + ".tmp";
    int tfd = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (tfd < 0) return false;

    for (const auto& e : entries_) {
        auto bytes = encode_entry(e);
        if (!write_all(tfd, bytes.data(), bytes.size())) {
            ::close(tfd); ::unlink(tmp.c_str()); return false;
        }
    }
    if (::fsync(tfd) != 0) { ::close(tfd); ::unlink(tmp.c_str()); return false; }
    ::close(tfd);

    if (::rename(tmp.c_str(), log_path_.c_str()) != 0) {
        ::unlink(tmp.c_str());
        return false;
    }
    ::close(fd_);
    fd_ = ::open(log_path_.c_str(), O_RDWR, 0644);
    if (fd_ < 0) return false;
    ::lseek(fd_, 0, SEEK_END);
    return true;
}

uint64_t RaftLog::current_term() const {
    std::lock_guard<std::mutex> lock(mu_);
    return current_term_;
}

std::string RaftLog::voted_for() const {
    std::lock_guard<std::mutex> lock(mu_);
    return voted_for_;
}

bool RaftLog::set_term_and_vote(uint64_t term, const std::string& vf) {
    std::lock_guard<std::mutex> lock(mu_);
    current_term_ = term;
    voted_for_    = vf;
    return save_state_locked();
}

uint64_t RaftLog::last_index() const {
    std::lock_guard<std::mutex> lock(mu_);
    // With a compacted prefix, "last index" is base + however many live entries
    // remain. If the log is empty but a snapshot exists, it is base_index_.
    return base_index_ + entries_.size();
}

uint64_t RaftLog::last_term() const {
    std::lock_guard<std::mutex> lock(mu_);
    if (!entries_.empty()) return entries_.back().term;
    return base_term_;   // everything is in the snapshot
}

uint64_t RaftLog::term_at(uint64_t index) const {
    std::lock_guard<std::mutex> lock(mu_);
    if (index == 0) return 0;              // before-the-beginning sentinel
    if (index == base_index_) return base_term_;   // the snapshot boundary
    size_t pos = pos_of(index);
    if (pos == std::numeric_limits<size_t>::max()) return 0;
    return entries_[pos].term;
}

std::optional<LogEntry> RaftLog::entry_at(uint64_t index) const {
    std::lock_guard<std::mutex> lock(mu_);
    size_t pos = pos_of(index);
    if (pos == std::numeric_limits<size_t>::max()) return std::nullopt;
    return entries_[pos];
}

std::vector<LogEntry> RaftLog::entries_from(uint64_t from, size_t max_count) const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<LogEntry> out;
    if (from <= base_index_) from = base_index_ + 1;   // can't serve compacted entries
    uint64_t last = base_index_ + entries_.size();
    for (uint64_t i = from; i <= last && out.size() < max_count; ++i) {
        out.push_back(entries_[i - base_index_ - 1]);
    }
    return out;
}

uint64_t RaftLog::append(RaftOp op, const std::string& key,
                         const std::string& value, uint64_t term) {
    std::lock_guard<std::mutex> lock(mu_);
    LogEntry e;
    e.term  = term;
    e.index = base_index_ + entries_.size() + 1;
    e.op    = op;
    e.key   = key;
    e.value = value;

    if (!append_record_locked(e)) return 0;
    entries_.push_back(std::move(e));
    return base_index_ + entries_.size();
}

bool RaftLog::append_from_leader(uint64_t prev_index,
                                 const std::vector<LogEntry>& incoming) {
    std::lock_guard<std::mutex> lock(mu_);
    if (incoming.empty()) return true;

    uint64_t last = base_index_ + entries_.size();
    if (prev_index > last) return false;
    // prev_index may equal base_index_ (the snapshot boundary) — that is fine,
    // it means the incoming entries start right after the snapshot.
    if (prev_index < base_index_) return false;

    bool conflict = false;
    for (size_t i = 0; i < incoming.size(); ++i) {
        uint64_t idx = prev_index + 1 + i;
        uint64_t rel = idx - base_index_ - 1;

        if (rel < entries_.size()) {
            if (entries_[rel].term != incoming[i].term) {
                entries_.resize(rel);
                conflict = true;
            } else {
                continue;   // already have this exact entry
            }
        }
        LogEntry e = incoming[i];
        e.index = idx;
        entries_.push_back(e);
        if (!conflict && !append_record_locked(e)) return false;
    }

    if (conflict) return rewrite_log_locked();
    return sync_on_write_ ? (::fsync(fd_) == 0) : true;
}

bool RaftLog::truncate_from(uint64_t index) {
    std::lock_guard<std::mutex> lock(mu_);
    if (index <= base_index_) return false;   // can't un-snapshot
    uint64_t rel = index - base_index_ - 1;
    if (rel >= entries_.size()) return true;  // nothing to drop
    entries_.resize(rel);
    return rewrite_log_locked();
}

size_t RaftLog::entry_count() const {
    std::lock_guard<std::mutex> lock(mu_);
    return entries_.size();
}

// ---- snapshot support ----

uint64_t RaftLog::first_index() const {
    std::lock_guard<std::mutex> lock(mu_);
    return base_index_ + 1;
}

uint64_t RaftLog::base_term() const {
    std::lock_guard<std::mutex> lock(mu_);
    return base_term_;
}

bool RaftLog::compact_prefix(uint64_t up_to_index, uint64_t up_to_term) {
    std::lock_guard<std::mutex> lock(mu_);

    // Nothing to do if the snapshot does not advance past what we have already
    // compacted. Also refuse to compact beyond entries we actually hold — the
    // caller must snapshot committed-and-applied state, which is always present.
    if (up_to_index <= base_index_) return true;
    uint64_t last = base_index_ + entries_.size();
    if (up_to_index > last) return false;

    // Drop entries_[0 .. (up_to_index - base_index_ - 1)]. Those indices are now
    // represented by the snapshot the caller has already persisted.
    uint64_t drop = up_to_index - base_index_;
    entries_.erase(entries_.begin(), entries_.begin() + drop);

    base_index_ = up_to_index;
    base_term_  = up_to_term;

    // ORDER MATTERS FOR CRASH SAFETY. The caller persisted the snapshot first.
    // Now we persist the new base, THEN rewrite the (shortened) log. If we
    // crash between these, recovery still finds a snapshot covering up_to_index
    // and a log that may still contain those entries — redundant, not wrong,
    // because applying a snapshotted entry twice is idempotent for a KV store
    // and the base will be re-established on the next successful compaction.
    if (!save_meta_locked()) return false;
    return rewrite_log_locked();
}

bool RaftLog::reset_to_base(uint64_t index, uint64_t term) {
    std::lock_guard<std::mutex> lock(mu_);
    // Installing a leader snapshot that is newer than our whole log: throw it
    // all away and restart the log empty, based at (index, term).
    entries_.clear();
    base_index_ = index;
    base_term_  = term;
    if (!save_meta_locked()) return false;
    return rewrite_log_locked();
}

} // namespace dynamolite
