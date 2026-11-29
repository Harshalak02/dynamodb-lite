#pragma once
#include "group_network.h"
#include "raft.h"
#include "replicated_store.h"
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace dynamolite {

// A physical server that hosts replicas of MANY partitions.
//
// This is the Phase 3 evolution of Phase 1's Node. A Phase 1 Node held plain
// Stores, one per partition it owned outright. A ReplicaNode holds
// ReplicatedStores — each one this node's replica of a partition's Raft group.
// For any given partition, this node is one of (typically) three replicas, and
// may be the leader or a follower, independently per partition.
//
// So a single ReplicaNode might simultaneously be:
//   - leader   of partition 3's group
//   - follower of partition 7's group
//   - follower of partition 9's group
//
// Each of those groups runs its own election timer and replication threads,
// entirely independent of the others. That independence is the whole point: a
// failure or a write storm in one group does not touch the others.
class ReplicaNode {
public:
    ReplicaNode(std::string id, std::string data_dir);
    ~ReplicaNode();

    const std::string& id() const { return id_; }

    // Begin hosting a replica of partition `pid`. `peers` is the full set of
    // node names in this partition's replica group (including this node). The
    // Raft group starts its own election timer immediately.
    bool host_replica(PartitionId pid,
                      const std::vector<std::string>& peers,
                      GroupNetwork* net,
                      const RaftConfig& cfg);

    bool drop_replica(PartitionId pid);

    // This node's replica of a partition, or nullptr if it hosts none.
    ReplicatedStore* replica(PartitionId pid);

    std::vector<PartitionId> partition_ids() const;
    size_t partition_count() const;
    size_t total_keys() const;

    void start();
    void stop();

private:
    std::string id_;
    std::string data_dir_;

    mutable std::mutex mu_;
    std::map<PartitionId, std::unique_ptr<ReplicatedStore>> replicas_;
    bool started_ = false;
};

} // namespace dynamolite
