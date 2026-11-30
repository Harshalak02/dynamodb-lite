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

struct SplitResult {
    bool        ok = false;
    PartitionId source_id = 0;
    PartitionId new_id = 0;
    std::string midpoint;
    std::vector<std::string> target_nodes;
    size_t      keys_moved = 0;
    std::string error;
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

    // ---- splitting under replication (the heart of Phase 4) ----
    //
    // Split partition `pid` at `midpoint`: the upper half [midpoint, end) moves
    // to a brand-new partition that is its own Raft group on `target_nodes`
    // (default: the rf least-loaded nodes). Both groups stay available for their
    // own ranges throughout, except for a brief write-freeze on the moving range.
    //
    // Pass an empty midpoint to split at the median of the source's live keys.
    SplitResult split(PartitionId pid,
                      const std::string& midpoint = "",
                      std::vector<std::string> target_nodes = {});

    // Split whichever partition currently holds the most keys. The manual
    // stand-in for the load-triggered auto-split below.
    SplitResult split_largest();

    // ---- automatic hot-partition splitting ----
    //
    // Scan every partition; if one exceeds `key_threshold` live keys, split it.
    // This is the Phase 4 automation: a partition that grows too large divides
    // itself without an operator issuing a command. Real DynamoDB triggers on
    // throughput and storage; key count is a clean, testable proxy.
    // Returns how many splits it performed this pass.
    int auto_split(size_t key_threshold);

    ClusterStats stats() const;
    size_t       total_keys() const;

    int replication_factor() const { return rf_; }

private:
    std::string least_loaded_node_excluding(const std::vector<std::string>& exclude) const;
    size_t partition_key_count(PartitionId pid);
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
