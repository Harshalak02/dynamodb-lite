#pragma once
#include "raft_log.h"
#include "raft_types.h"
#include "snapshot.h"
#include "transport.h"

#include <atomic>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace dynamolite {

struct RaftConfig {
    // Election timeout is randomized in [min, max]. The randomization is not a
    // detail — it is what breaks symmetry. If every node timed out at exactly
    // the same moment they would all become candidates simultaneously, split
    // the vote, and repeat forever. Random timeouts mean one node almost always
    // wakes first and wins before the others even start.
    int election_timeout_min_ms = 300;
    int election_timeout_max_ms = 600;

    // Must be comfortably below election_timeout_min so a healthy leader
    // refreshes followers well before any of them get restless. The paper's
    // rule of thumb is an order of magnitude.
    int heartbeat_interval_ms = 50;

    // fsync every log append. Off makes tests fast; on is what durability means.
    bool sync_on_write = true;

    // Take a snapshot and compact the log every this-many applied entries.
    // 0 disables snapshotting (the Phase 2 behavior, log grows forever).
    uint64_t snapshot_every = 0;
};

struct RaftStatus {
    std::string id;
    Role        role = Role::Follower;
    uint64_t    term = 0;
    std::string leader_id;
    uint64_t    last_log_index = 0;
    uint64_t    commit_index   = 0;
    uint64_t    last_applied   = 0;
    size_t      log_entries    = 0;
};

// A single Raft replica.
//
// ---------------------------------------------------------------------------
// WHAT RAFT ACTUALLY GUARANTEES
// ---------------------------------------------------------------------------
// Given 2f+1 replicas, Raft tolerates f failures while guaranteeing:
//
//   Election Safety   - at most one leader per term
//   Leader Append-Only- a leader never overwrites its own log
//   Log Matching      - two logs agreeing at an index agree on everything before
//   Leader Completeness - a committed entry is present in every future leader
//   State Machine Safety- no two nodes apply different commands at the same index
//
// The last one is what a user cares about: every replica ends up in the same
// state, in the same order, no matter what the network did.
//
// ---------------------------------------------------------------------------
// WHY A MAJORITY, AND WHY THAT IS THE WHOLE TRICK
// ---------------------------------------------------------------------------
// An entry is committed once it is on a MAJORITY of replicas. Any two
// majorities of the same set must share at least one member. So:
//
//   - a committed entry sits on at least one node in every possible majority
//   - a candidate needs a majority of votes to win
//   - voters refuse candidates whose logs are behind theirs
//
// Therefore any new leader's voting majority contains a node holding every
// committed entry, and that node would have refused to vote for a candidate
// missing them. A leader cannot be elected without all committed entries.
//
// The same overlap kills split brain. In a 3-node cluster partitioned 1 vs 2,
// the lone node cannot reach 2 votes and cannot commit anything. The pair can.
// Two independent majorities cannot exist, so two leaders cannot both commit.
//
// This is also why clusters are odd-sized: 4 nodes tolerate exactly as many
// failures as 3 (one), while needing more machines and more round trips.
class RaftNode {
public:
    // Invoked for each committed entry, in index order, exactly once.
    using ApplyFn = std::function<void(const LogEntry&)>;

    // Snapshot hooks (new in Phase 3). The state machine knows its own contents;
    // Raft only knows the log. So capturing and restoring state is delegated:
    //   SnapshotFn - hand back the ENTIRE current state as key/value pairs
    //   RestoreFn  - replace the state machine's contents with this state
    // These let Raft compact its log without understanding what the data means.
    using SnapshotFn = std::function<std::map<std::string, std::string>()>;
    using RestoreFn  = std::function<void(const std::map<std::string, std::string>&)>;

    static std::unique_ptr<RaftNode> create(const std::string& id,
                                            const std::vector<std::string>& peers,
                                            const std::string& dir,
                                            Transport* transport,
                                            ApplyFn apply,
                                            const RaftConfig& cfg = {});
    ~RaftNode();

    // Wire up snapshotting. Optional — without it, the log never compacts (the
    // Phase 2 behavior). `snapshot_every` is how many applied entries trigger an
    // automatic snapshot; 0 disables automatic snapshots (manual only).
    void enable_snapshots(SnapshotFn capture, RestoreFn restore,
                          uint64_t snapshot_every = 1000);

    // Take a snapshot now: capture state through last_applied, persist it,
    // compact the log prefix. Safe to call any time; returns the index covered.
    uint64_t take_snapshot();

    void start();   // begin ticking: election timer + per-peer replicators
    void stop();

    // ---- client entry point ----
    // Append a command and wait until it is committed. Returns false if this
    // node is not the leader, or if leadership was lost before commit.
    //
    // WHY WAIT FOR COMMIT INSTEAD OF ACKING ON APPEND: an entry in the leader's
    // log alone is not safe. If the leader dies before replicating it, a new
    // leader elected from the remaining nodes will not have it, and it
    // disappears. Acking early would be acking a write that can vanish — the
    // same lost-acknowledged-write bug Phase 0 was built to prevent, one layer
    // up.
    bool propose(RaftOp op, const std::string& key, const std::string& value,
                 int timeout_ms = 3000);

    bool        is_leader() const;
    std::string leader_id() const;
    uint64_t    current_term() const;
    Role        role() const;
    uint64_t    commit_index() const;
    uint64_t    last_applied() const;
    uint64_t    last_log_index() const;
    RaftStatus  status() const;
    const std::string& id() const { return id_; }

    // ---- RPC handlers, called by the transport on message arrival ----
    RequestVoteReply     handle_request_vote(const RequestVoteArgs& args);
    AppendEntriesReply   handle_append_entries(const AppendEntriesArgs& args);
    InstallSnapshotReply handle_install_snapshot(const InstallSnapshotArgs& args);

    // Test hook: force an immediate election attempt instead of waiting out the
    // timeout. Keeps tests fast and deterministic.
    void trigger_election();

private:
    RaftNode(std::string id, std::vector<std::string> peers,
             Transport* transport, ApplyFn apply, RaftConfig cfg);

    void election_loop();
    void replicator_loop(const std::string& peer);

    void become_follower_locked(uint64_t term, const std::string& leader);
    void become_candidate_locked();
    void become_leader_locked();

    void start_election();
    void advance_commit_locked();
    void apply_committed_locked(std::unique_lock<std::mutex>& lock);
    void maybe_snapshot_locked(std::unique_lock<std::mutex>& lock);
    uint64_t take_snapshot_locked(std::unique_lock<std::mutex>& lock);
    void reset_election_deadline_locked();
    bool election_timed_out_locked() const;
    size_t majority() const { return (peers_.size() + 1) / 2 + 1; }

    std::string              id_;
    std::vector<std::string> peers_;     // everyone except self
    Transport*               transport_ = nullptr;
    ApplyFn                  apply_;
    RaftConfig               cfg_;

    std::unique_ptr<RaftLog> log_;

    // Snapshot machinery (Phase 3). Null capture/restore means snapshots are
    // disabled and the log grows as in Phase 2.
    std::unique_ptr<SnapshotStore> snapshots_;
    SnapshotFn                     capture_state_;
    RestoreFn                      restore_state_;
    uint64_t                       snapshot_every_ = 0;
    uint64_t                       last_snapshot_index_ = 0;

    mutable std::mutex      mu_;
    std::condition_variable cv_;          // wakes replicators and commit waiters

    Role        role_ = Role::Follower;
    std::string leader_id_;
    uint64_t    commit_index_ = 0;
    uint64_t    last_applied_ = 0;
    bool        applying_     = false;  // guards the apply loop against reentry

    // Leader-only bookkeeping, reset on every election win.
    std::map<std::string, uint64_t> next_index_;   // next entry to send to peer
    std::map<std::string, uint64_t> match_index_;  // highest entry known replicated

    std::chrono::steady_clock::time_point election_deadline_;

    std::atomic<bool>        running_{false};
    std::thread              election_thread_;
    std::vector<std::thread> replicator_threads_;
};

} // namespace dynamolite
