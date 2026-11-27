#include "partition_map.h"

#include <fcntl.h>
#include <unistd.h>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>

namespace dynamolite {
namespace {

// Hex-encode so the on-disk format can hold arbitrary bytes, including the
// empty string (which means "unbounded") and keys containing spaces or
// newlines. A naive space-separated text format would corrupt both.
std::string hex_encode(const std::string& s) {
    static const char* digits = "0123456789abcdef";
    if (s.empty()) return "-";          // sentinel for unbounded
    std::string out;
    out.reserve(s.size() * 2);
    for (unsigned char c : s) {
        out.push_back(digits[c >> 4]);
        out.push_back(digits[c & 0xF]);
    }
    return out;
}

std::string hex_decode(const std::string& s) {
    if (s == "-") return "";
    std::string out;
    out.reserve(s.size() / 2);
    for (size_t i = 0; i + 1 < s.size(); i += 2) {
        auto nib = [](char c) -> int {
            if (c >= '0' && c <= '9') return c - '0';
            if (c >= 'a' && c <= 'f') return c - 'a' + 10;
            return 0;
        };
        out.push_back(static_cast<char>((nib(s[i]) << 4) | nib(s[i + 1])));
    }
    return out;
}

} // namespace

PartitionMap::PartitionMap(std::string path) : path_(std::move(path)) {}

std::unique_ptr<PartitionMap> PartitionMap::open(const std::string& path) {
    auto pm = std::unique_ptr<PartitionMap>(new PartitionMap(path));
    pm->load();   // absent file is fine — we start empty
    return pm;
}

bool PartitionMap::load() {
    std::ifstream in(path_);
    if (!in) return false;

    std::string line;
    while (std::getline(in, line)) {
        std::istringstream iss(line);
        std::string tag;
        if (!(iss >> tag)) continue;

        if (tag == "epoch") {
            iss >> epoch_;
        } else if (tag == "next_id") {
            iss >> next_id_;
        } else if (tag == "p") {
            PartitionInfo info;
            std::string start_hex, end_hex;
            iss >> info.id >> info.node_id >> start_hex >> end_hex;
            info.range.start = hex_decode(start_hex);
            info.range.end   = hex_decode(end_hex);
            by_start_[info.range.start] = info;
        }
    }
    return true;
}

bool PartitionMap::persist_locked() const {
    // Same atomic-rename trick as WAL compaction in Phase 0: write a complete
    // temp file, fsync it, then rename over the target. A crash leaves either
    // the entire old map or the entire new one.
    //
    // A partially-written partition map would be catastrophic in a way a
    // partially-written data file is not: it could describe a keyspace with a
    // gap or an overlap, and the cluster would silently misroute every request
    // in the affected range.
    const std::string tmp = path_ + ".tmp";

    {
        std::ofstream out(tmp, std::ios::trunc);
        if (!out) return false;
        out << "epoch " << epoch_ << "\n";
        out << "next_id " << next_id_ << "\n";
        for (const auto& [start, info] : by_start_) {
            out << "p " << info.id << " " << info.node_id << " "
                << hex_encode(info.range.start) << " "
                << hex_encode(info.range.end) << "\n";
        }
        out.flush();
        if (!out) return false;
    }

    int fd = ::open(tmp.c_str(), O_RDONLY);
    if (fd >= 0) { ::fsync(fd); ::close(fd); }

    if (::rename(tmp.c_str(), path_.c_str()) != 0) {
        ::unlink(tmp.c_str());
        return false;
    }
    return true;
}

PartitionId PartitionMap::create_initial(const std::string& node_id) {
    std::lock_guard<std::mutex> lock(mu_);
    if (!by_start_.empty()) return 0;   // already initialised

    PartitionInfo info;
    info.id      = next_id_++;
    info.range   = KeyRange::everything();
    info.node_id = node_id;

    by_start_[info.range.start] = info;
    epoch_++;
    persist_locked();
    return info.id;
}

std::optional<PartitionInfo> PartitionMap::lookup(const std::string& key) const {
    std::lock_guard<std::mutex> lock(mu_);
    lookups_++;

    if (by_start_.empty()) return std::nullopt;

    // PREDECESSOR SEARCH.
    // upper_bound(key) gives the first partition whose start is strictly
    // greater than `key`. The partition that actually owns `key` is the one
    // just before it. This is O(log n) and is the entire routing algorithm.
    auto it = by_start_.upper_bound(key);
    if (it == by_start_.begin()) return std::nullopt;  // key before first range
    --it;

    if (!it->second.range.contains(key)) return std::nullopt;
    return it->second;
}

std::optional<PartitionInfo> PartitionMap::get(PartitionId id) const {
    std::lock_guard<std::mutex> lock(mu_);
    for (const auto& [start, info] : by_start_) {
        if (info.id == id) return info;
    }
    return std::nullopt;
}

std::vector<PartitionInfo> PartitionMap::all() const {
    std::lock_guard<std::mutex> lock(mu_);
    // A full map fetch is a request hitting the metadata service, exactly like
    // a single-key lookup. It counts against the same load budget, so the
    // counter tracks both — otherwise the router would appear to generate zero
    // metadata traffic while actually calling this on every cache refresh.
    lookups_++;
    std::vector<PartitionInfo> out;
    out.reserve(by_start_.size());
    for (const auto& [start, info] : by_start_) out.push_back(info);
    return out;
}

std::vector<PartitionInfo> PartitionMap::overlapping(const KeyRange& r) const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<PartitionInfo> out;
    for (const auto& [start, info] : by_start_) {
        if (info.range.overlaps(r)) out.push_back(info);
    }
    return out;   // already in key order, since std::map iterates sorted
}

std::optional<PartitionInfo> PartitionMap::split(PartitionId id,
                                                 const std::string& midpoint,
                                                 const std::string& new_node_id) {
    std::lock_guard<std::mutex> lock(mu_);

    auto it = by_start_.end();
    for (auto i = by_start_.begin(); i != by_start_.end(); ++i) {
        if (i->second.id == id) { it = i; break; }
    }
    if (it == by_start_.end()) return std::nullopt;

    const KeyRange original = it->second.range;
    if (!original.valid_split_point(midpoint)) return std::nullopt;

    // Right half becomes a brand-new partition.
    PartitionInfo right;
    right.id      = next_id_++;
    right.range   = KeyRange(midpoint, original.end);
    right.node_id = new_node_id;

    // Left half keeps the original id and shrinks.
    it->second.range.end = midpoint;

    by_start_[right.range.start] = right;
    epoch_++;
    persist_locked();
    return right;
}

bool PartitionMap::move(PartitionId id, const std::string& new_node_id) {
    std::lock_guard<std::mutex> lock(mu_);
    for (auto& [start, info] : by_start_) {
        if (info.id == id) {
            info.node_id = new_node_id;
            epoch_++;
            persist_locked();
            return true;
        }
    }
    return false;
}

uint64_t PartitionMap::epoch() const {
    std::lock_guard<std::mutex> lock(mu_);
    return epoch_;
}

size_t PartitionMap::partition_count() const {
    std::lock_guard<std::mutex> lock(mu_);
    return by_start_.size();
}

uint64_t PartitionMap::lookup_count() const {
    std::lock_guard<std::mutex> lock(mu_);
    return lookups_;
}

void PartitionMap::reset_counters() {
    std::lock_guard<std::mutex> lock(mu_);
    lookups_ = 0;
}

std::string PartitionMap::verify() const {
    std::lock_guard<std::mutex> lock(mu_);
    if (by_start_.empty()) return "";

    // The first partition must start at the very bottom of the keyspace,
    // otherwise keys below it route nowhere.
    if (!by_start_.begin()->second.range.start.empty()) {
        return "first partition does not start at -inf";
    }

    const PartitionInfo* prev = nullptr;
    for (const auto& [start, info] : by_start_) {
        if (prev) {
            // Contiguity: previous range's end must be exactly this one's start.
            // Anything else is a gap (keys route nowhere) or an overlap
            // (keys route to two places and diverge).
            if (prev->range.end != info.range.start) {
                return "gap or overlap between partition " +
                       std::to_string(prev->id) + " " + prev->range.to_string() +
                       " and partition " + std::to_string(info.id) + " " +
                       info.range.to_string();
            }
        }
        prev = &info;
    }

    if (prev && !prev->range.end.empty()) {
        return "last partition does not extend to +inf";
    }
    return "";
}

} // namespace dynamolite
