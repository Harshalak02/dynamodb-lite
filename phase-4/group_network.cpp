#include "group_network.h"
#include "raft.h"

namespace dynamolite {

// A transport bound to one specific replica: it knows which partition group it
// belongs to and which node it is sending from. Peer IDs passed in are node
// names; this class pairs them with its own partition id to find the right
// destination replica.
class GroupTransport : public Transport {
public:
    GroupTransport(GroupNetwork* net, PartitionId pid, std::string from)
        : net_(net), pid_(pid), from_(std::move(from)) {}

    bool send_request_vote(const std::string& to, const RequestVoteArgs& args,
                           RequestVoteReply& reply) override {
        RaftNode* dest = gate(to);
        if (!dest) return false;
        reply = dest->handle_request_vote(args);
        return true;
    }

    bool send_append_entries(const std::string& to, const AppendEntriesArgs& args,
                             AppendEntriesReply& reply) override {
        RaftNode* dest = gate(to);
        if (!dest) return false;
        reply = dest->handle_append_entries(args);
        return true;
    }

    bool send_install_snapshot(const std::string& to, const InstallSnapshotArgs& args,
                               InstallSnapshotReply& reply) override {
        RaftNode* dest = gate(to);
        if (!dest) return false;
        reply = dest->handle_install_snapshot(args);
        return true;
    }

private:
    RaftNode* gate(const std::string& to) {
        std::lock_guard<std::mutex> lock(net_->mu_);
        if (!net_->reachable(pid_, from_, to)) return nullptr;
        return net_->find(pid_, to);
    }

    GroupNetwork* net_;
    PartitionId   pid_;
    std::string   from_;
};

void GroupNetwork::add_replica(PartitionId pid, const std::string& node,
                               RaftNode* raft) {
    std::lock_guard<std::mutex> lock(mu_);
    ReplicaAddr addr{pid, node};
    replicas_[addr] = raft;
    if (!transports_.count(addr)) {
        transports_[addr] = std::make_unique<GroupTransport>(this, pid, node);
    }
}

void GroupNetwork::remove_replica(PartitionId pid, const std::string& node) {
    std::lock_guard<std::mutex> lock(mu_);
    ReplicaAddr addr{pid, node};
    replicas_.erase(addr);
    // Keep the transport object alive: the Raft node may still hold a pointer to
    // it during shutdown. Dropping the replica mapping is enough to make it
    // undeliverable.
}

Transport* GroupNetwork::transport_for(PartitionId pid, const std::string& node) {
    std::lock_guard<std::mutex> lock(mu_);
    ReplicaAddr addr{pid, node};
    if (!transports_.count(addr)) {
        transports_[addr] = std::make_unique<GroupTransport>(this, pid, node);
    }
    return transports_[addr].get();
}

RaftNode* GroupNetwork::find(PartitionId pid, const std::string& node) const {
    auto it = replicas_.find(ReplicaAddr{pid, node});
    return it == replicas_.end() ? nullptr : it->second;
}

bool GroupNetwork::reachable(PartitionId pid, const std::string& from,
                             const std::string& to) const {
    if (dead_nodes_.count(from) || dead_nodes_.count(to)) return false;
    if (dead_replicas_.count(ReplicaAddr{pid, from})) return false;
    if (dead_replicas_.count(ReplicaAddr{pid, to}))   return false;
    return true;
}

void GroupNetwork::disconnect_node(const std::string& node) {
    std::lock_guard<std::mutex> lock(mu_);
    dead_nodes_.insert(node);
}

void GroupNetwork::reconnect_node(const std::string& node) {
    std::lock_guard<std::mutex> lock(mu_);
    dead_nodes_.erase(node);
}

void GroupNetwork::disconnect_replica(PartitionId pid, const std::string& node) {
    std::lock_guard<std::mutex> lock(mu_);
    dead_replicas_.insert(ReplicaAddr{pid, node});
}

void GroupNetwork::reconnect_replica(PartitionId pid, const std::string& node) {
    std::lock_guard<std::mutex> lock(mu_);
    dead_replicas_.erase(ReplicaAddr{pid, node});
}

void GroupNetwork::heal() {
    std::lock_guard<std::mutex> lock(mu_);
    dead_nodes_.clear();
    dead_replicas_.clear();
}

bool GroupNetwork::node_up(const std::string& node) const {
    std::lock_guard<std::mutex> lock(mu_);
    return dead_nodes_.count(node) == 0;
}

} // namespace dynamolite
