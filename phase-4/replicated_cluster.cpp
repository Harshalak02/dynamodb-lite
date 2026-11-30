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
    // Re-resolve the placement EVERY iteration, not once up front. A split may
    // move this key to a different partition mid-retry, and a write to the
    // frozen range on the old owner is deliberately rejected. Re-looking-up the
    // map each time is what lets the write follow the ownership flip and land on
    // the new owner once the split commits — the client just sees a slightly
    // slower write, never a lost or misrouted one.
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        auto pl = placement_for(key);
        if (pl) {
            auto* leader = leader_replica(pl->id);
            if (leader && leader->put(key, value, 1000)) return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return false;
}

bool ReplicatedCluster::del(const std::string& key, int timeout_ms) {
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        auto pl = placement_for(key);   // re-resolve each time, in case of a split
        if (pl) {
            auto* leader = leader_replica(pl->id);
            if (leader && leader->del(key, 1000)) return true;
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

// ---------------------------------------------------------------------------
// Splitting under replication — the hard part of Phase 4.
// ---------------------------------------------------------------------------

size_t ReplicatedCluster::partition_key_count(PartitionId pid) {
    // Count from whichever replica we can reach; the leader if possible.
    std::string ld = leader_of(pid);
    if (!ld.empty()) {
        auto* r = replica(pid, ld);
        if (r) return r->key_count();
    }
    Placement p;
    {
        std::lock_guard<std::mutex> lock(mu_);
        for (const auto& [s, pl] : by_start_) if (pl.id == pid) { p = pl; break; }
    }
    for (const auto& node : p.replicas) {
        auto* r = replica(pid, node);
        if (r) return r->key_count();
    }
    return 0;
}

std::string ReplicatedCluster::least_loaded_node_excluding(
        const std::vector<std::string>& exclude) const {
    const std::string* best = nullptr;
    size_t best_keys = SIZE_MAX;
    for (const auto& [id, node] : nodes_) {
        bool skip = false;
        for (const auto& e : exclude) if (e == id) { skip = true; break; }
        if (skip) continue;
        size_t k = node->total_keys();
        if (k < best_keys) { best_keys = k; best = &id; }
    }
    return best ? *best : std::string();
}

SplitResult ReplicatedCluster::split(PartitionId pid,
                                     const std::string& midpoint_in,
                                     std::vector<std::string> target_nodes) {
    SplitResult res;
    res.source_id = pid;

    // ---- locate the source partition and its current leader ----
    Placement src;
    {
        std::lock_guard<std::mutex> lock(mu_);
        bool found = false;
        for (const auto& [s, pl] : by_start_) if (pl.id == pid) { src = pl; found = true; break; }
        if (!found) { res.error = "no such partition"; return res; }
    }

    std::string src_leader = wait_for_leader(pid, 2000);
    if (src_leader.empty()) { res.error = "source partition has no leader"; return res; }
    auto* src_rs = replica(pid, src_leader);
    if (!src_rs) { res.error = "source leader replica missing"; return res; }

    // ---- choose the split point ----
    std::string midpoint = midpoint_in;
    if (midpoint.empty()) {
        auto all_keys = src_rs->keys();   // sorted
        if (all_keys.size() < 2) { res.error = "partition too small to split"; return res; }
        midpoint = all_keys[all_keys.size() / 2];
    }
    if (!src.range.valid_split_point(midpoint)) {
        res.error = "invalid split point";
        return res;
    }
    res.midpoint = midpoint;
    const KeyRange upper(midpoint, src.range.end);

    // ---- choose target nodes (a fresh replica set for the new group) ----
    if (target_nodes.empty()) {
        // Spread the new group across rf least-loaded nodes. We allow overlap
        // with the source's nodes — a node can host replicas of both partitions,
        // which is normal. We only avoid picking the same node twice.
        std::vector<std::string> chosen;
        while ((int)chosen.size() < rf_) {
            std::string n = least_loaded_node_excluding(chosen);
            if (n.empty()) break;
            chosen.push_back(n);
        }
        target_nodes = chosen;
    }
    if ((int)target_nodes.size() < rf_) {
        res.error = "not enough nodes for a full target replica group";
        return res;
    }
    res.target_nodes = target_nodes;

    // ===================================================================
    // STEP 1: FREEZE the upper range on the source leader.
    // From here, writes to the moving range are rejected (and the client
    // retries later against the new owner). Reads stay served by the source
    // until the map flips, so the range is never unreadable.
    // ===================================================================
    src_rs->freeze_range(upper);

    // ===================================================================
    // STEP 2: EXPORT the upper half from the source's committed state.
    // Because writes to this range are now frozen, this snapshot of the range
    // is stable — nothing new will be added to it on the source.
    // ===================================================================
    auto moved = src_rs->export_range(upper);
    res.keys_moved = moved.size();

    // ===================================================================
    // STEP 3: CREATE the target Raft group and SEED it with the data.
    // The new partition is a full consensus group. We host a replica on each
    // target node, wait for it to elect a leader, then write every moved key
    // through ITS log — so the new group reaches consensus on its initial
    // contents exactly the way all data enters a Raft group: via the log.
    // Nothing is visible to clients yet; the map still routes to the source.
    // ===================================================================
    const PartitionId new_pid = [&]{
        std::lock_guard<std::mutex> lock(mu_);
        return next_pid_++;
    }();

    for (const auto& node : target_nodes) {
        auto* n = this->node(node);
        if (!n) { res.error = "target node missing"; src_rs->unfreeze(); return res; }
        n->host_replica(new_pid, target_nodes, net_.get(), cfg_);
    }

    // Wait for the new group to elect a leader. We CANNOT use wait_for_leader()
    // here: that routes through the placement map, and the new partition is not
    // in the map yet (it goes in at step 4, the commit point). So we poll the
    // target replicas directly, by the node set we just created them on.
    auto find_new_leader = [&]() -> ReplicatedStore* {
        for (const auto& node : target_nodes) {
            if (net_ && !net_->node_up(node)) continue;
            auto* n = this->node(node);
            if (!n) continue;
            auto* rs = n->replica(new_pid);
            if (rs && rs->is_leader()) return rs;
        }
        return nullptr;
    };

    ReplicatedStore* new_rs = nullptr;
    {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(4000);
        while (std::chrono::steady_clock::now() < deadline) {
            new_rs = find_new_leader();
            if (new_rs) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
        }
    }
    if (!new_rs) {
        res.error = "target group failed to elect a leader";
        // Roll back the half-created group so it doesn't linger.
        for (const auto& node : target_nodes) {
            auto* n = this->node(node);
            if (n) n->drop_replica(new_pid);
        }
        src_rs->unfreeze();
        return res;
    }

    for (const auto& [k, v] : moved) {
        if (!new_rs->put(k, v, 3000)) {
            res.error = "failed to seed key into target group: " + k;
            src_rs->unfreeze();
            return res;
        }
    }

    // ===================================================================
    // STEP 4: COMMIT THE SPLIT — flip the placement map.
    // This is the single point at which ownership transfers. Before this line,
    // the source owns the whole range and serves it. After it, the target owns
    // the upper half and the source's range shrinks. There is no in-between
    // state a client can observe: routing reads the map under the lock.
    // ===================================================================
    {
        std::lock_guard<std::mutex> lock(mu_);
        // Shrink the source placement.
        auto it = by_start_.find(src.range.start);
        if (it != by_start_.end() && it->second.id == pid) {
            it->second.range.end = midpoint;
        }
        // Insert the new placement.
        Placement np;
        np.id = new_pid;
        np.range = upper;
        np.replicas = target_nodes;
        by_start_[upper.start] = np;
    }
    res.new_id = new_pid;

    // ===================================================================
    // STEP 5: CLEAN UP — drop the moved keys from the source, via its log.
    //
    // CRASH SAFETY: if we die before this, the source keeps stale copies of the
    // moved keys. But the map now routes those keys to the target, and the
    // source's own placement range no longer includes them, so no client can
    // ever read them from the source. Leaked space, never wrong answers —
    // exactly the Phase 1 guarantee, preserved under replication. The dangerous
    // ordering (dropping before the target is durable) is avoided: the target
    // was fully seeded and committed in step 3 before we touched the source.
    // ===================================================================
    src_rs->drop_range(upper);

    // The range is no longer the source's, so lift the freeze. The source will
    // now simply reject keys in that range by range-ownership, not by freeze.
    src_rs->unfreeze();

    res.ok = true;
    return res;
}

SplitResult ReplicatedCluster::split_largest() {
    PartitionId biggest = 0;
    size_t most = 0;
    for (const auto& pl : placements()) {
        size_t k = partition_key_count(pl.id);
        if (k > most) { most = k; biggest = pl.id; }
    }
    if (biggest == 0) {
        SplitResult r; r.error = "no splittable partition"; return r;
    }
    return split(biggest);
}

int ReplicatedCluster::auto_split(size_t key_threshold) {
    int splits = 0;
    // Snapshot the partition list first; splitting mutates the map.
    for (const auto& pl : placements()) {
        if (partition_key_count(pl.id) > key_threshold) {
            SplitResult r = split(pl.id);
            if (r.ok) splits++;
        }
    }
    return splits;
}

} // namespace dynamolite
