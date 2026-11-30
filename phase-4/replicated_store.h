#pragma once
#include "keyrange.h"
#include "raft.h"
#include "store.h"
#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace dynamolite {

enum class ReadMode {
    // Served only by the leader. The leader has every committed entry by the
    // Leader Completeness property, so this reflects all acknowledged writes.
    Strong,

    // Served by any replica, including followers that may be a few entries
    // behind. Cheap and scalable; may return a slightly stale value.
    Eventual,
};

// A replicated key-value store: one Raft group, one Store per replica.
//
// THE CONNECTION BETWEEN THE TWO LOGS IS WORTH BEING PRECISE ABOUT, because
// there are now two and they do different jobs:
//
//   raft.log   - the REPLICATED log. Ordered commands agreed on by a majority.
//                This is the source of truth for WHAT HAPPENED and IN WHAT ORDER.
//
//   wal.log    - the LOCAL storage log from Phase 0, inside each replica's
//                Store. Makes each replica's own state durable.
//
// The flow: a command is committed by Raft, then applied to the Store, which
// writes it to its own WAL and updates its in-memory table. Every replica
// applies the identical sequence of commands in the identical order, so every
// replica ends up in the identical state. That is the state machine replication
// model, and it is why "replicate the log, not the state" is the standard
// design — logs are ordered and comparable, arbitrary state is neither.
class ReplicatedStore {
public:
    static std::unique_ptr<ReplicatedStore> create(
        const std::string& id,
        const std::vector<std::string>& peers,
        const std::string& dir,
        Transport* transport,
        const RaftConfig& cfg = {});

    ~ReplicatedStore();

    void start();
    void stop();

    // Writes go through Raft and return only after a majority has the entry.
    bool put(const std::string& key, const std::string& value, int timeout_ms = 3000);
    bool del(const std::string& key, int timeout_ms = 3000);

    // Strong reads require leadership; eventual reads are served locally.
    std::optional<std::string> get(const std::string& key,
                                   ReadMode mode = ReadMode::Eventual);

    bool        is_leader() const;
    std::string leader_id() const;
    RaftStatus  status() const;
    RaftNode*   raft() { return raft_.get(); }

    size_t key_count() const;
    std::vector<std::string> keys() const;

    // ---- split support (new in Phase 4) ----
    //
    // FREEZING A RANGE. During a split, the upper half of the keyspace is being
    // moved to a new group. Once frozen, this store rejects WRITES for keys in
    // the frozen range — they would otherwise land here after the data was
    // already copied out, and be lost when the map flips to the new owner.
    // Reads stay allowed, so the range stays readable until ownership transfers.
    //
    // The freeze is a leader-side gate, set at the moment the coordinator begins
    // moving a range. It is intentionally simple: the map flip is the real
    // serialization point for ownership; the freeze just prevents a late write
    // from being silently dropped in the gap.
    void freeze_range(const KeyRange& r);
    void unfreeze();
    bool is_frozen(const std::string& key) const;

    // Read every key/value whose key falls in `r`. Used to export the upper half
    // to the new group. Served from this replica's committed state.
    std::vector<std::pair<std::string, std::string>> export_range(const KeyRange& r);

    // Delete every key in `r` through the Raft log, so all replicas drop them
    // consistently. Called on the source AFTER the move has committed.
    bool drop_range(const KeyRange& r, int timeout_ms = 5000);

private:
    ReplicatedStore() = default;

    std::unique_ptr<RaftNode> raft_;
    std::unique_ptr<Store>    store_;

    mutable std::mutex freeze_mu_;
    bool               has_freeze_ = false;
    KeyRange           frozen_;
};

} // namespace dynamolite
