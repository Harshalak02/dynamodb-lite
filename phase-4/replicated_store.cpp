#include "replicated_store.h"

#include <sys/stat.h>
#include <cerrno>

namespace dynamolite {
namespace {
bool ensure_dir(const std::string& d) {
    if (::mkdir(d.c_str(), 0755) == 0) return true;
    return errno == EEXIST;
}
} // namespace

ReplicatedStore::~ReplicatedStore() { stop(); }

std::unique_ptr<ReplicatedStore> ReplicatedStore::create(
        const std::string& id,
        const std::vector<std::string>& peers,
        const std::string& dir,
        Transport* transport,
        const RaftConfig& cfg) {

    if (!ensure_dir(dir)) return nullptr;

    auto rs = std::unique_ptr<ReplicatedStore>(new ReplicatedStore());

    Options sopts;
    sopts.sync_on_write = cfg.sync_on_write;
    rs->store_ = Store::open(dir + "/data", sopts);
    if (!rs->store_) return nullptr;

    Store* store = rs->store_.get();

    // THE APPLY CALLBACK — the bridge between consensus and storage.
    //
    // Raft calls this for every committed entry, in index order, exactly once.
    // It is the ONLY path by which data reaches the Store. Nothing writes to
    // storage without going through the log first, which is what guarantees
    // every replica sees the same commands in the same order.
    auto apply = [store](const LogEntry& e) {
        if (e.op == RaftOp::Put)        store->put(e.key, e.value);
        else if (e.op == RaftOp::Delete) store->del(e.key);
    };

    rs->raft_ = RaftNode::create(id, peers, dir + "/raft", transport, apply, cfg);
    if (!rs->raft_) return nullptr;

    // Wire snapshotting into the Raft group so its log doesn't grow forever.
    //
    // capture: hand Raft a full copy of the store's current contents.
    // restore: replace the store's contents with a snapshot's state. We clear
    //          by deleting every existing key first, then install the snapshot —
    //          the store has no bulk-replace primitive, and correctness only
    //          needs the end state to match.
    auto capture = [store]() -> std::map<std::string, std::string> {
        std::map<std::string, std::string> out;
        for (const auto& k : store->keys()) {
            auto v = store->get(k);
            if (v) out[k] = *v;
        }
        return out;
    };
    auto restore = [store](const std::map<std::string, std::string>& state) {
        for (const auto& k : store->keys()) store->del(k);
        for (const auto& [k, v] : state)    store->put(k, v);
    };

    if (cfg.snapshot_every > 0) {
        rs->raft_->enable_snapshots(capture, restore, cfg.snapshot_every);
    }

    return rs;
}

void ReplicatedStore::start() { if (raft_) raft_->start(); }
void ReplicatedStore::stop()  { if (raft_) raft_->stop(); }

bool ReplicatedStore::put(const std::string& key, const std::string& value,
                          int timeout_ms) {
    if (!raft_) return false;
    // Reject writes to a frozen (being-moved) range. Accepting one here would
    // land data in a store whose range is about to transfer to another group,
    // and it would be lost the moment the map flips. The caller retries against
    // the new owner once the split completes.
    if (is_frozen(key)) return false;
    // Note what does NOT happen here: we do not touch store_ directly. The
    // write only lands in storage via the apply callback, after commit. A
    // leader that wrote locally first and replicated second could acknowledge
    // data that a later leader never sees.
    return raft_->propose(RaftOp::Put, key, value, timeout_ms);
}

bool ReplicatedStore::del(const std::string& key, int timeout_ms) {
    if (!raft_) return false;
    if (is_frozen(key)) return false;
    return raft_->propose(RaftOp::Delete, key, "", timeout_ms);
}

void ReplicatedStore::freeze_range(const KeyRange& r) {
    std::lock_guard<std::mutex> lock(freeze_mu_);
    has_freeze_ = true;
    frozen_ = r;
}

void ReplicatedStore::unfreeze() {
    std::lock_guard<std::mutex> lock(freeze_mu_);
    has_freeze_ = false;
}

bool ReplicatedStore::is_frozen(const std::string& key) const {
    std::lock_guard<std::mutex> lock(freeze_mu_);
    return has_freeze_ && frozen_.contains(key);
}

std::vector<std::pair<std::string, std::string>>
ReplicatedStore::export_range(const KeyRange& r) {
    std::vector<std::pair<std::string, std::string>> out;
    if (!store_) return out;
    for (const auto& k : store_->keys(r.start, r.end)) {
        auto v = store_->get(k);
        if (v) out.emplace_back(k, *v);
    }
    return out;
}

bool ReplicatedStore::drop_range(const KeyRange& r, int timeout_ms) {
    if (!store_ || !raft_) return false;
    // Delete through the Raft log so every replica drops the moved keys in the
    // same committed order. Deleting directly on one store would diverge the
    // replicas. Snapshot the key list first so we're not iterating the store
    // while it mutates underneath us.
    auto to_drop = store_->keys(r.start, r.end);
    for (const auto& k : to_drop) {
        if (!raft_->propose(RaftOp::Delete, k, "", timeout_ms)) return false;
    }
    return true;
}

std::optional<std::string> ReplicatedStore::get(const std::string& key,
                                                ReadMode mode) {
    if (!store_) return std::nullopt;

    if (mode == ReadMode::Strong) {
        // Leadership is necessary for a strong read. It is not quite
        // sufficient in a fully rigorous implementation — a partitioned leader
        // can believe it still leads for up to one election timeout. Real Raft
        // fixes this with a read barrier: confirm leadership with a round of
        // heartbeats before answering. Noting the gap honestly rather than
        // claiming a guarantee we do not fully provide.
        if (!raft_ || !raft_->is_leader()) return std::nullopt;
    }
    return store_->get(key);
}

bool ReplicatedStore::is_leader() const {
    return raft_ && raft_->is_leader();
}

std::string ReplicatedStore::leader_id() const {
    return raft_ ? raft_->leader_id() : std::string();
}

RaftStatus ReplicatedStore::status() const {
    return raft_ ? raft_->status() : RaftStatus{};
}

size_t ReplicatedStore::key_count() const {
    return store_ ? store_->stats().live_keys : 0;
}

std::vector<std::string> ReplicatedStore::keys() const {
    return store_ ? store_->keys() : std::vector<std::string>{};
}

} // namespace dynamolite
