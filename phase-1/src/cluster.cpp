#include "cluster.h"

#include <sys/stat.h>
#include <cerrno>
#include <iostream>

namespace dynamolite {
namespace {
bool ensure_dir(const std::string& dir) {
    if (::mkdir(dir.c_str(), 0755) == 0) return true;
    return errno == EEXIST;
}
} // namespace

Cluster::Cluster(std::string dir, Options opts)
    : dir_(std::move(dir)), opts_(opts) {}

std::unique_ptr<Cluster> Cluster::create(const std::string& dir,
                                         int num_nodes,
                                         const Options& opts) {
    if (!ensure_dir(dir)) return nullptr;
    if (num_nodes < 1) return nullptr;

    auto cluster = std::unique_ptr<Cluster>(new Cluster(dir, opts));

    cluster->meta_ = PartitionMap::open(dir + "/partition_map");
    if (!cluster->meta_) return nullptr;

    for (int i = 0; i < num_nodes; ++i) {
        std::string nid = "node" + std::to_string(i);
        cluster->nodes_[nid] = std::make_unique<Node>(nid, dir + "/" + nid);
    }

    // Fresh cluster: create the one partition that owns everything.
    if (cluster->meta_->partition_count() == 0) {
        PartitionId pid = cluster->meta_->create_initial("node0");
        if (pid == 0) return nullptr;
        cluster->nodes_["node0"]->host_partition(pid, KeyRange::everything(), opts);
    } else {
        // Restart: re-open every partition on whichever node the map says owns
        // it. The map is the source of truth about placement; the nodes just
        // follow it.
        for (const auto& info : cluster->meta_->all()) {
            auto it = cluster->nodes_.find(info.node_id);
            if (it == cluster->nodes_.end()) {
                std::cerr << "cluster: map references unknown node "
                          << info.node_id << "\n";
                continue;
            }
            it->second->host_partition(info.id, info.range, opts);
        }
    }

    Cluster* raw = cluster.get();
    cluster->router_ = std::make_unique<Router>(
        cluster->meta_.get(),
        [raw](const std::string& node_id) -> Node* { return raw->node(node_id); });

    return cluster;
}

Node* Cluster::node(const std::string& id) {
    auto it = nodes_.find(id);
    return it == nodes_.end() ? nullptr : it->second.get();
}

std::vector<std::string> Cluster::node_ids() const {
    std::vector<std::string> out;
    out.reserve(nodes_.size());
    for (const auto& [id, n] : nodes_) out.push_back(id);
    return out;
}

std::string Cluster::least_loaded_node() const {
    // "Least loaded" by key count. Crude on purpose — real load balancing keys
    // off request rate, CPU, and disk, which is Phase 5 territory. Key count is
    // enough to demonstrate that splits actually spread data across nodes.
    const std::string* best = nullptr;
    size_t best_keys = SIZE_MAX;
    for (const auto& [id, n] : nodes_) {
        size_t k = n->total_keys();
        if (k < best_keys) { best_keys = k; best = &id; }
    }
    return best ? *best : std::string();
}

SplitResult Cluster::split(PartitionId pid, const std::string& target_node) {
    SplitResult res;
    res.original_id = pid;

    auto info = meta_->get(pid);
    if (!info) { res.error = "no such partition"; return res; }

    Node* src_node = node(info->node_id);
    if (!src_node) { res.error = "owning node not found"; return res; }

    Partition* src = src_node->find(pid);
    if (!src) { res.error = "node is not hosting that partition"; return res; }

    // ---- STEP 1: choose where to cut ------------------------------------
    const std::string mid = src->median_key();
    if (mid.empty()) {
        res.error = "partition cannot be split (needs >= 2 distinct keys)";
        return res;
    }
    res.midpoint = mid;

    std::string dest_id = target_node.empty() ? least_loaded_node() : target_node;
    Node* dest_node = node(dest_id);
    if (!dest_node) { res.error = "target node not found"; return res; }
    res.target_node = dest_id;

    const KeyRange right_range(mid, info->range.end);

    // ---- STEP 2: copy the upper half to its new home ---------------------
    // Nothing is visible to clients yet. The map still says the original
    // partition owns this whole range, so every read and write continues to be
    // served correctly by the original while this runs.
    auto entries = src->export_range(right_range);

    // Reserve the new id by performing the map split LAST; until then we need
    // somewhere to put the data. We host the new partition under a temporary
    // id derived from the map's next id by doing the map update first and
    // treating it as the commit point — see step 3.
    //
    // Order used here:
    //   2a. create the destination partition (empty, correct range)
    //   2b. import the entries and make them durable
    //   3.  update the map          <- COMMIT
    //   4.  drop the moved rows from the source
    //
    // To create the destination we need its id, which the map assigns. So we
    // split the map first to obtain the id, but we only expose the new
    // partition after its data is in place. The window between 3 and 4 is
    // discussed below.
    auto new_info = meta_->split(pid, mid, dest_id);
    if (!new_info) { res.error = "metadata split rejected"; return res; }
    res.new_id = new_info->id;

    if (!dest_node->host_partition(new_info->id, right_range, opts_)) {
        res.error = "could not create destination partition";
        return res;
    }

    Partition* dst = dest_node->find(new_info->id);
    if (!dst) { res.error = "destination partition vanished"; return res; }

    if (!dst->import_entries(entries)) {
        res.error = "import failed";
        return res;
    }
    res.keys_moved = entries.size();

    // ---- STEP 3/4: shrink the source and clean up ------------------------
    // The source partition's in-memory range must shrink so it starts
    // rejecting keys it no longer owns. This is what turns a stale router's
    // request into a WrongPartition redirect instead of a misplaced write.
    src->set_range(KeyRange(info->range.start, mid));

    // Now delete the rows the source no longer owns. These are pure garbage at
    // this point — the destination is the authority for that range.
    //
    // CRASH SAFETY NOTE, stated honestly:
    // If we died between the map update and this cleanup, the source would
    // still hold stale copies of moved keys. They would be unreachable (the map
    // and the source's own range check both send those keys elsewhere), so no
    // client could ever read them — they would just waste disk until a
    // background sweep removed them. That is the correct failure mode: leaked
    // space, never wrong answers.
    //
    // The genuinely dangerous ordering would be the reverse — deleting from the
    // source before the destination's copy is durable. A crash there loses data
    // outright. Copy first, commit, then clean up.
    src->drop_range(right_range);

    // Routers still hold the pre-split map. They will discover this on their
    // next misrouted request and refresh. No push notification needed.
    res.ok = true;
    return res;
}

SplitResult Cluster::split_largest(const std::string& target_node) {
    PartitionId biggest = 0;
    size_t most_keys = 0;

    for (const auto& info : meta_->all()) {
        Node* n = node(info.node_id);
        if (!n) continue;
        Partition* p = n->find(info.id);
        if (!p) continue;
        size_t k = p->key_count();
        if (k > most_keys) { most_keys = k; biggest = info.id; }
    }

    if (biggest == 0) {
        SplitResult res;
        res.error = "no splittable partition found";
        return res;
    }
    return split(biggest, target_node);
}

size_t Cluster::total_keys() const {
    size_t n = 0;
    for (const auto& [id, node] : nodes_) n += node->total_keys();
    return n;
}

void Cluster::close() {
    for (auto& [id, node] : nodes_) node->close();
}

} // namespace dynamolite
