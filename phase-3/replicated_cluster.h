#pragma once
#include "group_network.h"
#include "keyrange.h"
#include "replica_node.h"
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace dynamolite {

// Where one partition lives: its key range and the set of nodes replicating it.
struct Placement {
    PartitionId              id = 0;
    KeyRange                 range;
    std::vector<std::string> replicas;   // node names hosting this partition's group
};

struct ClusterStats {
    size_t partitions = 0;
    size_t nodes = 0;
    size_t total_keys = 0;
    size_t leaders_found = 0;   // partitions with a currently-reachable leader
};

// The full Phase 3 system: Phase 1's partitioning over Phase 2's consensus.
//
// Every partition is a Raft group of `replication_factor` replicas spread across
// distinct nodes. The placement map records, for each partition, its key range
// and which nodes hold its replicas. A write is routed to the right partition by
// key, then to that partition group's current leader.
//
// This is the architecture the DynamoDB paper describes: a table split into
// partitions, each partition replicated and kept consistent by its own consensus
// group (the paper uses multi-Paxos; we use Raft, same role). Hundreds of such
// groups run in parallel, which is what lets the system scale writes — no single
// leader or log is in the path of every request.
class ReplicatedCluster {
public:
    // Creates `num_nodes` nodes and one initial partition (owning the whole
    // keyspace) replicated across the first `replication_factor` of them.
    //
    // Just like a real DynamoDB table: it begins as ONE partition's group and
    // splits into more as data grows (splitting under replication is Phase 4;
    // here splits can be requested manually to exercise the machinery).
    static std::unique_ptr<ReplicatedCluster> create(
        const std::string& dir,
        int num_nodes,
        int replication_factor = 3,
        const RaftConfig& cfg = {});

    ~ReplicatedCluster();

    void start();
    void stop();

    // ---- client operations (routed by key to the owning partition's leader) ----
    bool put(const std::string& key, const std::string& value, int timeout_ms = 3000);
    bool del(const std::string& key, int timeout_ms = 3000);
    std::optional<std::string> get(const std::string& key,
                                   ReadMode mode = ReadMode::Eventual);

    // Which partition owns this key, and who leads its group right now.
    std::optional<Placement> placement_for(const std::string& key);
    std::string leader_of(PartitionId pid);

    // ---- introspection / test hooks ----
    GroupNetwork*            net() { return net_.get(); }
    ReplicaNode*             node(const std::string& id);
    std::vector<std::string> node_ids() const;
    std::vector<Placement>   placements() const;
    ReplicatedStore*         replica(PartitionId pid, const std::string& node);

    // Wait until a partition's group has a reachable leader. Returns its node id.
    std::string wait_for_leader(PartitionId pid, int timeout_ms = 3000);

    ClusterStats stats() const;
    size_t       total_keys() const;

    int replication_factor() const { return rf_; }

private:
    ReplicatedCluster(std::string dir, RaftConfig cfg, int rf);

    // Find the partition owning `key` (predecessor search over placements).
    std::optional<Placement> lookup(const std::string& key) const;
    // Current leader's ReplicatedStore for a partition, or nullptr.
    ReplicatedStore* leader_replica(PartitionId pid);

    std::string dir_;
    RaftConfig  cfg_;
    int         rf_;

    std::unique_ptr<GroupNetwork>                        net_;
    std::map<std::string, std::unique_ptr<ReplicaNode>>  nodes_;

    mutable std::mutex mu_;
    std::map<std::string, Placement> by_start_;   // placement map, keyed by range.start
    PartitionId next_pid_ = 1;
};

} // namespace dynamolite
