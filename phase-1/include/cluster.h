#pragma once
#include "node.h"
#include "partition_map.h"
#include "router.h"
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace dynamolite {

struct SplitResult {
    bool        ok = false;
    PartitionId original_id = 0;
    PartitionId new_id = 0;
    std::string midpoint;
    std::string target_node;
    size_t      keys_moved = 0;
    std::string error;
};

// Ties the pieces together: a metadata service, some nodes, and a router.
//
// This is the "auto admin" role from the DynamoDB paper, minus the automation —
// the component that knows about the cluster as a whole and performs
// administrative operations no single node could do alone.
//
// In Phase 1 everything runs inside one process. Phase 2 turns each Node into a
// separate process behind gRPC; this class becomes a control-plane service that
// talks to them over the network. The split protocol below does not change.
class Cluster {
public:
    // Creates `num_nodes` nodes named node0..node{n-1} and, if the map is
    // empty, one initial partition covering the whole keyspace on node0.
    //
    // Every DynamoDB table starts exactly this way: one partition owning
    // everything, splitting only as data and traffic demand it. You do not
    // pre-shard into 64 pieces and hope.
    static std::unique_ptr<Cluster> create(const std::string& dir,
                                           int num_nodes,
                                           const Options& opts = {});

    Router*       router() { return router_.get(); }
    PartitionMap* meta()   { return meta_.get(); }
    Node*         node(const std::string& id);

    std::vector<std::string> node_ids() const;

    // Split a partition in half and hand the upper half to another node.
    // `target_node` empty means "pick the least loaded node".
    SplitResult split(PartitionId pid, const std::string& target_node = "");

    // Split whichever partition currently holds the most keys. This is the
    // manual stand-in for Phase 4's automatic hot-partition detection.
    SplitResult split_largest(const std::string& target_node = "");

    // Total live keys across every partition on every node.
    size_t total_keys() const;

    void close();

private:
    Cluster(std::string dir, Options opts);
    std::string least_loaded_node() const;

    std::string dir_;
    Options     opts_;

    std::unique_ptr<PartitionMap>                 meta_;
    std::map<std::string, std::unique_ptr<Node>>  nodes_;
    std::unique_ptr<Router>                       router_;
};

} // namespace dynamolite
