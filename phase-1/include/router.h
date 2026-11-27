#pragma once
#include "node.h"
#include "partition_map.h"
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <vector>

namespace dynamolite {

struct RouterStats {
    uint64_t requests       = 0;
    uint64_t cache_hits     = 0;
    uint64_t cache_misses   = 0;
    uint64_t redirects      = 0;  // stale cache caught by a partition/node
    uint64_t refreshes      = 0;  // times we pulled a fresh map
    uint64_t failed         = 0;

    double hit_rate() const {
        uint64_t total = cache_hits + cache_misses;
        return total ? static_cast<double>(cache_hits) / total : 0.0;
    }
};

// THE REQUEST ROUTER — the front door of the cluster.
//
// Clients talk only to this. It answers "where does this key live?" and
// forwards the request there. It stores no data of its own.
//
// ---------------------------------------------------------------------------
// WHY THE CACHE EXISTS (the single most important idea in this file)
// ---------------------------------------------------------------------------
// The naive router consults the metadata service on every request:
//
//     client -> router -> METADATA -> router -> storage node -> back
//
// That is a second network round trip on the critical path of every read and
// every write, and it aims the cluster's entire request volume at one service.
// At DynamoDB's scale that service is the first thing to fall over, and when it
// does, nothing routes and the whole system is down.
//
// So the router caches the partition map locally:
//
//     client -> router (cache hit) -> storage node -> back
//
// The map is small and changes only on split or move, so the hit rate is
// enormous. The real DynamoDB reports 99.75%.
//
// ---------------------------------------------------------------------------
// WHY A STALE CACHE IS SAFE
// ---------------------------------------------------------------------------
// A cache that can be wrong sounds alarming for a database. It is fine here
// because the cache is never trusted as the authority. Three things protect us:
//
//   1. Partition::put/get/del reject keys outside their range  -> WrongPartition
//   2. Node::find returns nullptr for partitions it doesn't host
//   3. On either signal, the router refreshes its map and retries
//
// The storage layer is the authority on what it owns. The cache is a hint that
// is usually right and always checked. A misrouted request gets bounced, not
// silently misapplied — which is the difference between a slow request and
// silent data loss.
//
// This is the same pattern as a TLB, an ARP cache, or a DNS resolver: cache
// aggressively, verify at the destination, invalidate on mismatch.
class Router {
public:
    // `node_lookup` maps a node id to a Node*. In Phase 1 that is a hash table
    // lookup in our own process. In Phase 2 it becomes "open a gRPC channel to
    // that host" — and nothing else in this class changes.
    Router(PartitionMap* meta, std::function<Node*(const std::string&)> node_lookup);

    bool put(const std::string& key, const std::string& value, uint64_t* seq_out = nullptr);
    bool get(const std::string& key, std::string* value_out, bool* found_out);
    bool del(const std::string& key, bool* existed_out = nullptr);

    // A range scan may span several partitions. The router visits each
    // overlapping partition in key order and concatenates the results.
    //
    // This is the hidden cost of partitioning, and worth internalising: a scan
    // that was one local operation in Phase 0 is now a scatter-gather across N
    // nodes, and it gets slower as the cluster grows. It is exactly why real
    // DynamoDB pushes you toward single-partition queries and treats full
    // table scans as something to avoid.
    std::vector<std::string> scan(const std::string& start = "",
                                  const std::string& end = "");

    // Force the next request to reload the map. Exposed for tests and for the
    // CLI, so cache behaviour can be demonstrated on demand.
    void invalidate_cache();

    // Where would this key go, according to the cache right now?
    std::optional<PartitionInfo> route(const std::string& key);

    RouterStats stats() const;
    void reset_stats();
    uint64_t cached_epoch() const;

private:
    // Returns the partition owning `key`, refreshing the cache on a miss.
    std::optional<PartitionInfo> lookup_cached(const std::string& key);
    void refresh_locked();

    PartitionMap*                            meta_;
    std::function<Node*(const std::string&)> node_lookup_;

    mutable std::mutex mu_;
    std::map<std::string, PartitionInfo> cache_;       // keyed by range.start
    uint64_t                             cache_epoch_ = 0;
    bool                                 cache_valid_ = false;

    mutable RouterStats stats_;
};

} // namespace dynamolite
