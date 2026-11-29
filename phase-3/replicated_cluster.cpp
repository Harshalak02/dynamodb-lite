#include "replicated_cluster.h"

#include <sys/stat.h>
#include <cerrno>
#include <chrono>
#include <thread>

namespace dynamolite {
namespace {
bool ensure_dir(const std::string& d) {
    if (::mkdir(d.c_str(), 0755) == 0) return true;
    return errno == EEXIST;
}
} // namespace

ReplicatedCluster::ReplicatedCluster(std::string dir, RaftConfig cfg, int rf)
    : dir_(std::move(dir)), cfg_(cfg), rf_(rf) {}

ReplicatedCluster::~ReplicatedCluster() { stop(); }

std::unique_ptr<ReplicatedCluster> ReplicatedCluster::create(
        const std::string& dir, int num_nodes, int replication_factor,
        const RaftConfig& cfg) {
    if (num_nodes < replication_factor) return nullptr;   // can't place a full group
    if (!ensure_dir(dir)) return nullptr;

    auto c = std::unique_ptr<ReplicatedCluster>(
        new ReplicatedCluster(dir, cfg, replication_factor));
    c->net_ = std::make_unique<GroupNetwork>();

    std::vector<std::string> all_nodes;
    for (int i = 0; i < num_nodes; ++i) {
        std::string nid = "n" + std::to_string(i);
        all_nodes.push_back(nid);
        c->nodes_[nid] = std::make_unique<ReplicaNode>(nid, dir + "/" + nid);
    }

    // One initial partition owning the whole keyspace, replicated across the
    // first rf nodes. Every table starts life as exactly one group.
    Placement p;
    p.id    = c->next_pid_++;
    p.range = KeyRange::everything();
    for (int i = 0; i < replication_factor; ++i) p.replicas.push_back(all_nodes[i]);

    for (const auto& node : p.replicas) {
        c->nodes_[node]->host_replica(p.id, p.replicas, c->net_.get(), cfg);
    }
    c->by_start_[p.range.start] = p;

    return c;
}

void ReplicatedCluster::start() {
    for (auto& [id, node] : nodes_) node->start();
}

void ReplicatedCluster::stop() {
    for (auto& [id, node] : nodes_) node->stop();
}

ReplicaNode* ReplicatedCluster::node(const std::string& id) {
    auto it = nodes_.find(id);
    return it == nodes_.end() ? nullptr : it->second.get();
}

std::vector<std::string> ReplicatedCluster::node_ids() const {
    std::vector<std::string> out;
    for (const auto& [id, n] : nodes_) out.push_back(id);
    return out;
}

std::vector<Placement> ReplicatedCluster::placements() const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<Placement> out;
    for (const auto& [start, p] : by_start_) out.push_back(p);
    return out;
}

ReplicatedStore* ReplicatedCluster::replica(PartitionId pid, const std::string& node) {
    auto* n = this->node(node);
    return n ? n->replica(pid) : nullptr;
}

std::optional<Placement> ReplicatedCluster::lookup(const std::string& key) const {
    // Predecessor search, identical to Phase 1: the owning partition is the one
    // whose range.start is the greatest value not exceeding the key.
    if (by_start_.empty()) return std::nullopt;
    auto it = by_start_.upper_bound(key);
    if (it == by_start_.begin()) return std::nullopt;
    --it;
    if (!it->second.range.contains(key)) return std::nullopt;
    return it->second;
}

std::optional<Placement> ReplicatedCluster::placement_for(const std::string& key) {
    std::lock_guard<std::mutex> lock(mu_);
    return lookup(key);
}

ReplicatedStore* ReplicatedCluster::leader_replica(PartitionId pid) {
    // Ask each replica of this partition whether it currently believes it leads.
    // This is the Phase 3 version of routing: within the right partition group,
    // find the node whose replica is the leader.
    Placement p;
    {
        std::lock_guard<std::mutex> lock(mu_);
        bool found = false;
        for (const auto& [start, pl] : by_start_) {
            if (pl.id == pid) { p = pl; found = true; break; }
        }
        if (!found) return nullptr;
    }
    for (const auto& node : p.replicas) {
        // Skip replicas on nodes the network considers down. A just-partitioned
        // leader keeps believing it leads for up to one election timeout; from a
        // client's perspective it is unreachable and useless, so we must not
        // route to it. This mirrors a real client that simply cannot connect to
        // a dead node regardless of what that node thinks its role is.
        if (net_ && !net_->node_up(node)) continue;
        auto* n = this->node(node);
        if (!n) continue;
        auto* rs = n->replica(pid);
        if (rs && rs->is_leader()) return rs;
    }
    return nullptr;
}

std::string ReplicatedCluster::leader_of(PartitionId pid) {
    auto* rs = leader_replica(pid);
    return rs ? rs->status().id : std::string();
}

std::string ReplicatedCluster::wait_for_leader(PartitionId pid, int timeout_ms) {
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        auto* rs = leader_replica(pid);
        if (rs) return rs->status().id;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return std::string();
}

bool ReplicatedCluster::put(const std::string& key, const std::string& value,
                            int timeout_ms) {
    auto pl = placement_for(key);
    if (!pl) return false;

    // Route to the owning partition's group, then to its leader. A brief retry
    // loop tolerates an election in progress — the group may be mid-failover
    // for a few hundred milliseconds, exactly like a real leader change.
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        auto* leader = leader_replica(pl->id);
        if (leader) {
            if (leader->put(key, value, 1000)) return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return false;
}

bool ReplicatedCluster::del(const std::string& key, int timeout_ms) {
    auto pl = placement_for(key);
    if (!pl) return false;

    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        auto* leader = leader_replica(pl->id);
        if (leader) {
            if (leader->del(key, 1000)) return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return false;
}

std::optional<std::string> ReplicatedCluster::get(const std::string& key, ReadMode mode) {
    auto pl = placement_for(key);
    if (!pl) return std::nullopt;

    if (mode == ReadMode::Strong) {
        auto* leader = leader_replica(pl->id);
        if (!leader) return std::nullopt;
        return leader->get(key, ReadMode::Strong);
    }

    // Eventual read: any replica of the partition will do. Prefer the leader if
    // we can see one (freshest), else the first reachable follower.
    auto* leader = leader_replica(pl->id);
    if (leader) return leader->get(key, ReadMode::Eventual);

    for (const auto& node : pl->replicas) {
        auto* n = this->node(node);
        if (!n) continue;
        auto* rs = n->replica(pl->id);
        if (rs) return rs->get(key, ReadMode::Eventual);
    }
    return std::nullopt;
}

ClusterStats ReplicatedCluster::stats() const {
    ClusterStats s;
    s.nodes = nodes_.size();
    {
        std::lock_guard<std::mutex> lock(mu_);
        s.partitions = by_start_.size();
    }
    // total_keys from the leaders of each partition (the authoritative count).
    auto pls = placements();
    for (const auto& pl : pls) {
        for (const auto& node : pl.replicas) {
            auto it = nodes_.find(node);
            if (it == nodes_.end()) continue;
            auto* rs = it->second->replica(pl.id);
            if (rs && rs->is_leader()) {
                s.leaders_found++;
                s.total_keys += rs->key_count();
                break;
            }
        }
    }
    return s;
}

size_t ReplicatedCluster::total_keys() const {
    return stats().total_keys;
}

} // namespace dynamolite
