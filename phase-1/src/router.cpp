#include "router.h"
#include <algorithm>

namespace dynamolite {

Router::Router(PartitionMap* meta,
               std::function<Node*(const std::string&)> node_lookup)
    : meta_(meta), node_lookup_(std::move(node_lookup)) {}

void Router::refresh_locked() {
    // Pull the whole map. It is small — a few hundred bytes per partition —
    // so fetching all of it is cheaper than fetching one entry at a time and
    // means subsequent lookups for *any* key are local.
    cache_.clear();
    for (const auto& info : meta_->all()) {
        cache_[info.range.start] = info;
    }
    cache_epoch_ = meta_->epoch();
    cache_valid_ = true;
    stats_.refreshes++;
}

std::optional<PartitionInfo> Router::lookup_cached(const std::string& key) {
    std::lock_guard<std::mutex> lock(mu_);

    if (!cache_valid_) {
        stats_.cache_misses++;
        refresh_locked();
    } else {
        stats_.cache_hits++;
    }

    if (cache_.empty()) return std::nullopt;

    // Same predecessor search the metadata service does, but against our own
    // local copy — no network hop, no load on the metadata service.
    auto it = cache_.upper_bound(key);
    if (it == cache_.begin()) return std::nullopt;
    --it;

    if (!it->second.range.contains(key)) return std::nullopt;
    return it->second;
}

void Router::invalidate_cache() {
    std::lock_guard<std::mutex> lock(mu_);
    cache_valid_ = false;
}

std::optional<PartitionInfo> Router::route(const std::string& key) {
    return lookup_cached(key);
}

bool Router::put(const std::string& key, const std::string& value,
                 uint64_t* seq_out) {
    stats_.requests++;

    // Two attempts. The first may use a stale cache; if the destination says
    // "not mine", we refresh and try once more with an authoritative map.
    //
    // Why exactly two and not a loop: a correct refresh always produces a map
    // at least as new as the one that failed, so one retry is sufficient under
    // normal operation. An unbounded retry loop would turn a persistent bug
    // (say, a partition that genuinely has no home) into a hang instead of a
    // clean error.
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto info = lookup_cached(key);
        if (!info) { stats_.failed++; return false; }

        Node* node = node_lookup_(info->node_id);
        if (!node) { invalidate_cache(); stats_.redirects++; continue; }

        Partition* part = node->find(info->id);
        if (!part) {
            // The node isn't hosting this partition — our map is out of date.
            invalidate_cache();
            stats_.redirects++;
            continue;
        }

        auto st = part->put(key, value, seq_out);
        if (st == Partition::Status::Ok) return true;

        if (st == Partition::Status::WrongPartition) {
            // Right node, but the partition's range moved under us — almost
            // certainly a split we haven't seen yet.
            invalidate_cache();
            stats_.redirects++;
            continue;
        }
        break;  // a real storage error; retrying will not help
    }

    stats_.failed++;
    return false;
}

bool Router::get(const std::string& key, std::string* value_out, bool* found_out) {
    stats_.requests++;

    for (int attempt = 0; attempt < 2; ++attempt) {
        auto info = lookup_cached(key);
        if (!info) { stats_.failed++; return false; }

        Node* node = node_lookup_(info->node_id);
        if (!node) { invalidate_cache(); stats_.redirects++; continue; }

        Partition* part = node->find(info->id);
        if (!part) { invalidate_cache(); stats_.redirects++; continue; }

        auto st = part->get(key, value_out, found_out);
        if (st == Partition::Status::Ok) return true;
        if (st == Partition::Status::WrongPartition) {
            invalidate_cache();
            stats_.redirects++;
            continue;
        }
        break;
    }

    stats_.failed++;
    return false;
}

bool Router::del(const std::string& key, bool* existed_out) {
    stats_.requests++;

    for (int attempt = 0; attempt < 2; ++attempt) {
        auto info = lookup_cached(key);
        if (!info) { stats_.failed++; return false; }

        Node* node = node_lookup_(info->node_id);
        if (!node) { invalidate_cache(); stats_.redirects++; continue; }

        Partition* part = node->find(info->id);
        if (!part) { invalidate_cache(); stats_.redirects++; continue; }

        auto st = part->del(key, existed_out);
        if (st == Partition::Status::Ok) return true;
        if (st == Partition::Status::WrongPartition) {
            invalidate_cache();
            stats_.redirects++;
            continue;
        }
        break;
    }

    stats_.failed++;
    return false;
}

std::vector<std::string> Router::scan(const std::string& start,
                                      const std::string& end) {
    stats_.requests++;

    // Always use an authoritative map for a scan. A stale map could omit a
    // partition entirely, and unlike a point lookup there is no destination to
    // bounce the request back — a missing partition would just silently produce
    // fewer results, which looks like "those keys don't exist".
    invalidate_cache();

    std::vector<std::string> out;
    const KeyRange want(start, end);

    // overlapping() returns partitions in key order, and each partition returns
    // its own keys sorted, so simple concatenation yields globally sorted
    // output. That only holds because partitions own contiguous ranges — with
    // hash partitioning we would have to merge-sort the results instead.
    for (const auto& info : meta_->overlapping(want)) {
        Node* node = node_lookup_(info.node_id);
        if (!node) continue;
        Partition* part = node->find(info.id);
        if (!part) continue;

        for (const auto& k : part->keys(start, end)) out.push_back(k);
    }
    return out;
}

RouterStats Router::stats() const {
    std::lock_guard<std::mutex> lock(mu_);
    return stats_;
}

void Router::reset_stats() {
    std::lock_guard<std::mutex> lock(mu_);
    stats_ = RouterStats{};
}

uint64_t Router::cached_epoch() const {
    std::lock_guard<std::mutex> lock(mu_);
    return cache_epoch_;
}

} // namespace dynamolite
