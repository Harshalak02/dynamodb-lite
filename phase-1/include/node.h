#pragma once
#include "partition.h"
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace dynamolite {

// A storage node: one server, hosting many partitions.
//
// THE KEY INSIGHT OF THIS FILE — partitions from DIFFERENT tables and different
// key ranges live together on the same node. A node is not "the machine that
// owns keys a-through-m". It is a box with disk and CPU that happens to be
// hosting some set of partitions right now, and that set changes over time as
// partitions split and move.
//
// That decoupling is what makes elastic scaling possible. When a partition gets
// hot, you split it and hand half to a different node — without moving anything
// else, and without the key ranges of other partitions changing at all.
//
// In Phase 1 a Node is a plain object inside our process. In Phase 2 it becomes
// a separate OS process behind a gRPC server. The interface below is
// deliberately shaped like a network service (look up by id, act, return a
// status) so that transition changes the transport and nothing else.
class Node {
public:
    Node(std::string id, std::string data_dir);
    ~Node();

    const std::string& id() const { return id_; }

    // Start hosting a partition. Creates (or reopens) its storage directory.
    bool host_partition(PartitionId pid, const KeyRange& range,
                        const Options& opts = {});

    // Stop hosting a partition. `delete_data` controls whether its files go
    // away — false is what a "move" wants, so the data can be verified on the
    // destination before the source is discarded.
    bool drop_partition(PartitionId pid, bool delete_data = false);

    // nullptr if this node is not hosting that partition. A router working from
    // a stale map will hit this, and it is the second half of the staleness
    // safety net: Partition catches "right node, wrong range", this catches
    // "wrong node entirely".
    Partition* find(PartitionId pid);

    std::vector<PartitionId> partition_ids() const;
    size_t partition_count() const;
    size_t total_keys() const;

    const std::string& data_dir() const { return data_dir_; }
    void close();

private:
    std::string id_;
    std::string data_dir_;

    mutable std::mutex mu_;
    std::map<PartitionId, std::unique_ptr<Partition>> partitions_;
};

} // namespace dynamolite
