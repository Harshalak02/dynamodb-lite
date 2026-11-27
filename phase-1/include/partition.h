#pragma once
#include "keyrange.h"
#include "partition_map.h"
#include "store.h"
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace dynamolite {

// One partition: a Phase 0 Store plus the key range it is responsible for.
//
// The Store underneath is completely unchanged from Phase 0 — same WAL, same
// checksums, same crash recovery. That is the payoff of building the storage
// layer properly first: partitioning is a layer ON TOP, not a rewrite.
//
// THE RANGE CHECK IS NOT DEFENSIVE PROGRAMMING, IT IS THE SAFETY NET.
// A partition refuses any key outside its range, returning WrongPartition.
// This matters because routers cache the partition map, and caches go stale.
// A router holding a pre-split map will confidently send "elephant" to the
// partition that owned it a moment ago. Without this check, the write would
// land in a partition that no longer owns that key — invisible data loss, since
// every future read would route to the new owner and find nothing.
//
// With the check, the stale router gets told "not mine", refreshes, and retries.
// The server is the authority on what it owns; the cache is only a hint.
class Partition {
public:
    enum class Status {
        Ok,
        WrongPartition,  // key is outside this partition's range
        Error,
    };

    static const char* status_name(Status s);

    static std::unique_ptr<Partition> open(PartitionId id,
                                           const KeyRange& range,
                                           const std::string& dir,
                                           const Options& opts = {});

    PartitionId id() const { return id_; }
    const KeyRange& range() const { return range_; }

    // Called after a split commits, to shrink this partition's range.
    void set_range(const KeyRange& r) { range_ = r; }

    Status put(const std::string& key, const std::string& value, uint64_t* seq_out);
    Status get(const std::string& key, std::string* value_out, bool* found_out);
    Status del(const std::string& key, bool* existed_out);

    // Keys this partition holds, sorted. Optional sub-range filter.
    std::vector<std::string> keys(const std::string& start = "",
                                  const std::string& end = "") const;

    size_t key_count() const;

    // The key to split at: the median of what this partition currently holds.
    //
    // Median, not arithmetic midpoint of the range. Splitting ["a","z") at "m"
    // sounds fair but if every key starts with "user:" you get one empty
    // partition and one unchanged one. Splitting at the median of actual stored
    // keys guarantees a real 50/50 division of the data that exists.
    //
    // Returns "" if the partition cannot be meaningfully split (fewer than 2
    // keys, or every key identical to the range start).
    std::string median_key() const;

    // Read out every key/value whose key falls in `r`. Used by split to copy
    // data to the new partition before the map is updated.
    std::vector<std::pair<std::string, std::string>> export_range(const KeyRange& r) const;

    // Write entries in. Used by the new partition during a split.
    bool import_entries(const std::vector<std::pair<std::string, std::string>>& entries);

    // Delete every key in `r`. Called only AFTER the split has committed, to
    // clean up rows this partition no longer owns.
    size_t drop_range(const KeyRange& r);

    bool compact();
    Stats stats() const;
    void close();

private:
    Partition(PartitionId id, KeyRange range, std::unique_ptr<Store> store);

    PartitionId            id_;
    KeyRange               range_;
    std::unique_ptr<Store> store_;
};

} // namespace dynamolite
