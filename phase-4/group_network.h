#pragma once
#include "partition_map.h"
#include "transport.h"
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>

namespace dynamolite {

class RaftNode;

// A network for MANY Raft groups at once.
//
// THE CENTRAL NEW IDEA OF PHASE 3:
// In Phase 2 there was one Raft group, so "send to node n1" was unambiguous. Now
// every partition is its own Raft group, and one physical node hosts replicas of
// many partitions simultaneously — it can be LEADER for partition 7 and FOLLOWER
// for partition 12 at the same instant. So a message is no longer addressed to a
// node; it is addressed to a (partition, node) pair: "the replica of partition 7
// living on node n1".
//
// WHY THIS IS THE RIGHT DESIGN AND NOT ONE BIG RAFT GROUP:
// You could replicate the whole database through a single Raft log. DynamoDB does
// not, and neither do we, for one reason: parallelism. With one group, every
// write in the entire system serializes through one leader and one log. A hot
// partition's traffic would stall every other key range. With one group PER
// partition, hundreds of leaders commit in parallel, each handling only its own
// slice. A storm of writes to partition 7 never touches partition 12's latency.
//
// The fault injector works at (partition, node) granularity too, so a test can
// fail just one partition's replica on one node while every other group keeps
// running — which is exactly the kind of partial failure a real cluster sees and
// a single-group model can't even express.
class GroupNetwork {
public:
    // The address of one Raft replica: which partition, on which node.
    struct ReplicaAddr {
        PartitionId partition;
        std::string node;
        bool operator<(const ReplicaAddr& o) const {
            if (partition != o.partition) return partition < o.partition;
            return node < o.node;
        }
    };

    void add_replica(PartitionId pid, const std::string& node, RaftNode* raft);
    void remove_replica(PartitionId pid, const std::string& node);

    // A Transport scoped to one replica. The Raft group uses peer IDs that are
    // plain node names ("n1"); this transport tags them with its own partition
    // id before delivery, so group 7's traffic can only ever reach group 7's
    // replicas.
    Transport* transport_for(PartitionId pid, const std::string& node);

    // ---- fault injection, per node AND per replica ----

    // Kill an entire node: every replica it hosts, for every partition, goes
    // dark. Models a machine crash.
    void disconnect_node(const std::string& node);
    void reconnect_node(const std::string& node);

    // Kill just ONE partition's replica on one node, leaving that node's other
    // partitions healthy. Models a single corrupted/stuck replica — the partial
    // failure a per-partition design is built to tolerate.
    void disconnect_replica(PartitionId pid, const std::string& node);
    void reconnect_replica(PartitionId pid, const std::string& node);

    void heal();

    bool node_up(const std::string& node) const;

private:
    friend class GroupTransport;

    RaftNode* find(PartitionId pid, const std::string& node) const;
    bool reachable(PartitionId pid, const std::string& from, const std::string& to) const;

    mutable std::mutex mu_;
    std::map<ReplicaAddr, RaftNode*> replicas_;
    std::map<ReplicaAddr, std::unique_ptr<Transport>> transports_;

    std::set<std::string>  dead_nodes_;
    std::set<ReplicaAddr>  dead_replicas_;
};

} // namespace dynamolite
