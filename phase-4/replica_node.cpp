#include "replica_node.h"

#include <sys/stat.h>
#include <cerrno>

namespace dynamolite {
namespace {
bool ensure_dir(const std::string& d) {
    if (::mkdir(d.c_str(), 0755) == 0) return true;
    return errno == EEXIST;
}
} // namespace

ReplicaNode::ReplicaNode(std::string id, std::string data_dir)
    : id_(std::move(id)), data_dir_(std::move(data_dir)) {
    ensure_dir(data_dir_);
}

ReplicaNode::~ReplicaNode() { stop(); }

bool ReplicaNode::host_replica(PartitionId pid,
                               const std::vector<std::string>& peers,
                               GroupNetwork* net,
                               const RaftConfig& cfg) {
    std::lock_guard<std::mutex> lock(mu_);
    if (replicas_.count(pid)) return false;

    // Each partition-replica gets its own directory, so its Raft log, snapshot,
    // and Store are fully isolated from every other partition this node hosts.
    // Moving or dropping one partition never disturbs another's files.
    const std::string dir = data_dir_ + "/p" + std::to_string(pid);

    // The transport is scoped to (this partition, this node), so this group's
    // messages can only reach this group's replicas.
    Transport* transport = net->transport_for(pid, id_);

    auto rs = ReplicatedStore::create(id_, peers, dir, transport, cfg);
    if (!rs) return false;

    // Register with the network BEFORE starting, so the first vote request can
    // already be delivered to us.
    net->add_replica(pid, id_, rs->raft());

    if (started_) rs->start();
    replicas_[pid] = std::move(rs);
    return true;
}

bool ReplicaNode::drop_replica(PartitionId pid) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = replicas_.find(pid);
    if (it == replicas_.end()) return false;
    it->second->stop();
    replicas_.erase(it);
    return true;
}

ReplicatedStore* ReplicaNode::replica(PartitionId pid) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = replicas_.find(pid);
    return it == replicas_.end() ? nullptr : it->second.get();
}

std::vector<PartitionId> ReplicaNode::partition_ids() const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<PartitionId> out;
    out.reserve(replicas_.size());
    for (const auto& [pid, rs] : replicas_) out.push_back(pid);
    return out;
}

size_t ReplicaNode::partition_count() const {
    std::lock_guard<std::mutex> lock(mu_);
    return replicas_.size();
}

size_t ReplicaNode::total_keys() const {
    std::lock_guard<std::mutex> lock(mu_);
    size_t n = 0;
    for (const auto& [pid, rs] : replicas_) n += rs->key_count();
    return n;
}

void ReplicaNode::start() {
    std::lock_guard<std::mutex> lock(mu_);
    started_ = true;
    for (auto& [pid, rs] : replicas_) rs->start();
}

void ReplicaNode::stop() {
    std::lock_guard<std::mutex> lock(mu_);
    for (auto& [pid, rs] : replicas_) rs->stop();
    started_ = false;
}

} // namespace dynamolite
