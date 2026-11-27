#include "partition.h"
#include <algorithm>

namespace dynamolite {

const char* Partition::status_name(Status s) {
    switch (s) {
        case Status::Ok:             return "Ok";
        case Status::WrongPartition: return "WrongPartition";
        case Status::Error:          return "Error";
    }
    return "?";
}

Partition::Partition(PartitionId id, KeyRange range, std::unique_ptr<Store> store)
    : id_(id), range_(std::move(range)), store_(std::move(store)) {}

std::unique_ptr<Partition> Partition::open(PartitionId id,
                                           const KeyRange& range,
                                           const std::string& dir,
                                           const Options& opts) {
    auto store = Store::open(dir, opts);
    if (!store) return nullptr;
    return std::unique_ptr<Partition>(new Partition(id, range, std::move(store)));
}

Partition::Status Partition::put(const std::string& key,
                                 const std::string& value,
                                 uint64_t* seq_out) {
    // Range check BEFORE touching storage. A stale router must not be able to
    // write a key into a partition that no longer owns it.
    if (!range_.contains(key)) return Status::WrongPartition;

    uint64_t seq = store_->put(key, value);
    if (seq == 0) return Status::Error;
    if (seq_out) *seq_out = seq;
    return Status::Ok;
}

Partition::Status Partition::get(const std::string& key,
                                 std::string* value_out,
                                 bool* found_out) {
    if (!range_.contains(key)) return Status::WrongPartition;

    auto v = store_->get(key);
    if (found_out) *found_out = v.has_value();
    if (v && value_out) *value_out = *v;
    return Status::Ok;
}

Partition::Status Partition::del(const std::string& key, bool* existed_out) {
    if (!range_.contains(key)) return Status::WrongPartition;

    bool existed = store_->del(key);
    if (existed_out) *existed_out = existed;
    return Status::Ok;
}

std::vector<std::string> Partition::keys(const std::string& start,
                                         const std::string& end) const {
    return store_->keys(start, end);
}

size_t Partition::key_count() const {
    return store_->stats().live_keys;
}

std::string Partition::median_key() const {
    auto ks = store_->keys();   // already sorted — this is why Phase 0 used std::map
    if (ks.size() < 2) return "";

    const std::string& mid = ks[ks.size() / 2];

    // The median must be a legal split point. If it equals the range start,
    // the left half would be empty and the right half identical to the
    // original — the split would "succeed" while changing nothing, and any
    // caller retrying on a hot partition would loop forever.
    if (!range_.valid_split_point(mid)) return "";
    return mid;
}

std::vector<std::pair<std::string, std::string>>
Partition::export_range(const KeyRange& r) const {
    std::vector<std::pair<std::string, std::string>> out;
    for (const auto& k : store_->keys(r.start, r.end)) {
        auto v = store_->get(k);
        if (v) out.emplace_back(k, *v);
    }
    return out;
}

bool Partition::import_entries(
        const std::vector<std::pair<std::string, std::string>>& entries) {
    for (const auto& [k, v] : entries) {
        // Bypass the range check deliberately: during a split the importing
        // partition is created with its final range, so entries being moved in
        // are already in-range. Going through put() would work too, but this
        // keeps the failure mode explicit.
        if (!range_.contains(k)) return false;
        if (store_->put(k, v) == 0) return false;
    }
    return true;
}

size_t Partition::drop_range(const KeyRange& r) {
    // Snapshot the key list before deleting. Mutating the store while iterating
    // the same store's key view would be undefined behaviour.
    auto to_drop = store_->keys(r.start, r.end);
    size_t n = 0;
    for (const auto& k : to_drop) {
        if (store_->del(k)) n++;
    }
    return n;
}

bool Partition::compact() { return store_->compact(); }

Stats Partition::stats() const { return store_->stats(); }

void Partition::close() { if (store_) store_->close(); }

} // namespace dynamolite
