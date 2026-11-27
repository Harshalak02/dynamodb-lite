#pragma once
#include "keyrange.h"
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace dynamolite {

using PartitionId = uint64_t;

struct PartitionInfo {
    PartitionId id = 0;
    KeyRange    range;
    std::string node_id;   // which node currently hosts this partition
};

// THE METADATA SERVICE.
//
// This is the single most important component in the system, and also the
// smallest. It answers exactly one question:
//
//     "given this key, which partition owns it, and which node holds it?"
//
// Every read and every write in the cluster depends on the answer. If this is
// wrong, writes go to the wrong node. If this is unavailable, nothing routes at
// all. That is why the DynamoDB paper spends so much effort keeping load OFF
// the metadata service (router caches, MemDS) rather than making it faster.
//
// INVARIANT — the map always tiles the entire keyspace:
//   - partitions are contiguous: each range's `end` is the next range's `start`
//   - the first range starts at "" and the last ends at ""
//   - no gaps (every key routes somewhere), no overlaps (every key routes to
//     exactly one place)
//
// A gap means a key that cannot be written. An overlap means two partitions
// both accept writes for the same key and silently diverge. verify() checks
// both, and the tests assert it after every split.
//
// LOOKUP IS O(log n), NOT O(n).
// Partitions are stored in a std::map keyed by range.start. To find the owner
// of a key we use upper_bound(key) and step back one — the classic
// "predecessor search" over sorted boundaries. With a million partitions that
// is ~20 comparisons instead of a million.
//
// WHY METADATA IS PERSISTED DIFFERENTLY FROM DATA:
// The map is tiny (a few hundred bytes per partition) and changes rarely (only
// on split or move). So we rewrite the whole file atomically on every change
// instead of running a write-ahead log. Different access pattern, different
// storage strategy — a real lesson in not applying one hammer everywhere.
class PartitionMap {
public:
    // Loads an existing map from `path`, or starts empty if the file is absent.
    static std::unique_ptr<PartitionMap> open(const std::string& path);

    // Create the very first partition, owning the entire keyspace.
    // Every cluster starts as one partition and splits from there — exactly how
    // a real DynamoDB table begins life.
    PartitionId create_initial(const std::string& node_id);

    // Which partition owns this key? Returns nullopt only if the map is empty.
    std::optional<PartitionInfo> lookup(const std::string& key) const;

    std::optional<PartitionInfo> get(PartitionId id) const;

    // All partitions, in key order.
    std::vector<PartitionInfo> all() const;

    // Partitions whose range overlaps `r`, in key order. This is what a
    // multi-partition scan iterates over.
    std::vector<PartitionInfo> overlapping(const KeyRange& r) const;

    // Split `id` at `midpoint`. The original keeps [start, midpoint); a new
    // partition is created for [midpoint, end) and assigned to `new_node_id`.
    //
    // THIS CALL IS THE COMMIT POINT OF A SPLIT. Data is copied to the new
    // partition and made durable BEFORE this is called. Until the map changes,
    // the original partition is still the authority and readers see consistent
    // results. After it changes, the new partition is the authority. There is
    // no window where both or neither is true.
    std::optional<PartitionInfo> split(PartitionId id,
                                       const std::string& midpoint,
                                       const std::string& new_node_id);

    // Reassign a partition to a different node (no data movement here — the
    // caller moves the data, then calls this to publish the change).
    bool move(PartitionId id, const std::string& new_node_id);

    // Bumped on every change. Routers compare their cached epoch against this
    // to notice their cache is stale — the cheapest possible invalidation
    // signal, one integer instead of diffing the whole map.
    uint64_t epoch() const;

    size_t partition_count() const;

    // Assert the tiling invariant. Returns an error description, or "" if valid.
    std::string verify() const;

    // How many times lookup() was called. Proxy for "load on the metadata
    // service" — the number the router's cache exists to keep small.
    uint64_t lookup_count() const;
    void reset_counters();

private:
    explicit PartitionMap(std::string path);
    bool persist_locked() const;
    bool load();

    std::string path_;
    mutable std::mutex mu_;

    // Keyed by range.start, so std::map keeps boundaries sorted for us.
    std::map<std::string, PartitionInfo> by_start_;

    uint64_t    epoch_    = 0;
    PartitionId next_id_  = 1;
    mutable uint64_t lookups_ = 0;
};

} // namespace dynamolite
