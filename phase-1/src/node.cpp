#include "node.h"

#include <sys/stat.h>
#include <cerrno>
#include <cstdlib>
#include <iostream>

namespace dynamolite {
namespace {

bool ensure_dir(const std::string& dir) {
    if (::mkdir(dir.c_str(), 0755) == 0) return true;
    return errno == EEXIST;
}

void remove_tree(const std::string& dir) {
    std::string cmd = "rm -rf '" + dir + "'";
    if (std::system(cmd.c_str()) != 0) { /* best effort */ }
}

} // namespace

Node::Node(std::string id, std::string data_dir)
    : id_(std::move(id)), data_dir_(std::move(data_dir)) {
    ensure_dir(data_dir_);
}

Node::~Node() { close(); }

bool Node::host_partition(PartitionId pid, const KeyRange& range,
                          const Options& opts) {
    std::lock_guard<std::mutex> lock(mu_);
    if (partitions_.count(pid)) return false;   // already hosting it

    // Each partition gets its own directory, so each has its own independent
    // WAL. This is deliberate and important: partitions must be movable and
    // splittable one at a time. A single shared log for the whole node would
    // mean moving one partition requires untangling its records from everyone
    // else's.
    //
    // It also removes Phase 0's single-mutex bottleneck for free — two
    // partitions on the same node now take different locks, so writes to
    // different key ranges proceed in parallel.
    const std::string dir = data_dir_ + "/p" + std::to_string(pid);
    auto part = Partition::open(pid, range, dir, opts);
    if (!part) return false;

    partitions_[pid] = std::move(part);
    return true;
}

bool Node::drop_partition(PartitionId pid, bool delete_data) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = partitions_.find(pid);
    if (it == partitions_.end()) return false;

    it->second->close();
    partitions_.erase(it);

    if (delete_data) {
        remove_tree(data_dir_ + "/p" + std::to_string(pid));
    }
    return true;
}

Partition* Node::find(PartitionId pid) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = partitions_.find(pid);
    return it == partitions_.end() ? nullptr : it->second.get();
}

std::vector<PartitionId> Node::partition_ids() const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<PartitionId> out;
    out.reserve(partitions_.size());
    for (const auto& [pid, part] : partitions_) out.push_back(pid);
    return out;
}

size_t Node::partition_count() const {
    std::lock_guard<std::mutex> lock(mu_);
    return partitions_.size();
}

size_t Node::total_keys() const {
    std::lock_guard<std::mutex> lock(mu_);
    size_t n = 0;
    for (const auto& [pid, part] : partitions_) n += part->key_count();
    return n;
}

void Node::close() {
    std::lock_guard<std::mutex> lock(mu_);
    for (auto& [pid, part] : partitions_) part->close();
    partitions_.clear();
}

} // namespace dynamolite
