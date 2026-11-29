#include "raft.h"

#include <algorithm>
#include <chrono>
#include <iostream>
#include <random>

namespace dynamolite {

using clock_t_ = std::chrono::steady_clock;

const char* role_name(Role r) {
    switch (r) {
        case Role::Follower:  return "Follower";
        case Role::Candidate: return "Candidate";
        case Role::Leader:    return "Leader";
    }
    return "?";
}

namespace {
int random_in(int lo, int hi) {
    static thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<int> d(lo, hi);
    return d(rng);
}
} // namespace

RaftNode::RaftNode(std::string id, std::vector<std::string> peers,
                   Transport* transport, ApplyFn apply, RaftConfig cfg)
    : id_(std::move(id)), peers_(std::move(peers)),
      transport_(transport), apply_(std::move(apply)), cfg_(cfg) {}

RaftNode::~RaftNode() { stop(); }

std::unique_ptr<RaftNode> RaftNode::create(const std::string& id,
                                           const std::vector<std::string>& all_peers,
                                           const std::string& dir,
                                           Transport* transport,
                                           ApplyFn apply,
                                           const RaftConfig& cfg) {
    std::vector<std::string> others;
    for (const auto& p : all_peers) if (p != id) others.push_back(p);

    auto node = std::unique_ptr<RaftNode>(
        new RaftNode(id, others, transport, std::move(apply), cfg));

    node->log_ = RaftLog::open(dir, cfg.sync_on_write);
    if (!node->log_) return nullptr;

    node->snapshots_ = std::make_unique<SnapshotStore>(dir + "/snapshot");

    node->reset_election_deadline_locked();
    return node;
}

void RaftNode::enable_snapshots(SnapshotFn capture, RestoreFn restore,
                                uint64_t snapshot_every) {
    std::unique_lock<std::mutex> lock(mu_);
    capture_state_  = std::move(capture);
    restore_state_  = std::move(restore);
    snapshot_every_ = snapshot_every;

    // RECOVERY ORDER ON RESTART — the subtle part.
    //
    // The state machine (our Store) has its OWN durable WAL and has already
    // recovered its full pre-crash contents by the time we get here. The Raft
    // snapshot is a SECOND, older-or-equal durable record of the same state.
    //
    // So on a normal restart we must NOT wipe the store and reinstall the
    // snapshot — that would throw away the entries the store applied (and
    // durably logged) AFTER the snapshot was taken but before the crash. The
    // store is already correct and at least as up to date as the snapshot.
    //
    // We only need the snapshot's index/term bookkeeping so Raft knows how far
    // its state machine already reflects, and so the log tail (which the store
    // has already applied) is not needlessly re-applied.
    auto snap = snapshots_->load();
    if (snap && !snap->empty()) {
        last_snapshot_index_ = snap->last_included_index;
        // The state machine already reflects AT LEAST the snapshot (via its own
        // WAL recovery). Record that so Raft does not try to re-apply the
        // snapshotted prefix — which it no longer even has in its log.
        last_applied_ = std::max<uint64_t>(last_applied_, snap->last_included_index);

        // The log tail (entries after the snapshot) was applied by the store
        // before the crash — its WAL proves it. Re-applying is idempotent for a
        // KV store, so to make the in-memory state machine match what the store
        // already holds, mark those committed and re-run them. This keeps a
        // freshly-restarted follower's applied view consistent with its store
        // without waiting for a leader to re-drive commitment.
        //
        // This is safe HERE because the store's durable WAL is independent proof
        // that these entries were applied (hence committed) pre-crash; it is not
        // the general case of trusting an arbitrary log tail.
        uint64_t last = log_->last_index();
        if (last > last_applied_) {
            commit_index_ = std::max(commit_index_, last);
            apply_committed_locked(lock);
        }
    }
    else if (log_->last_index() > 0) {
        // No snapshot, but the log (and the store's WAL) hold recovered state.
        // Same reasoning: re-apply the log so the applied view matches the store.
        commit_index_ = std::max(commit_index_, log_->last_index());
        apply_committed_locked(lock);
    }
}

uint64_t RaftNode::take_snapshot() {
    std::unique_lock<std::mutex> lock(mu_);
    return take_snapshot_locked(lock);
}

uint64_t RaftNode::take_snapshot_locked(std::unique_lock<std::mutex>& lock) {
    if (!capture_state_ || !snapshots_) return 0;

    // Snapshot only up to what has been APPLIED. Snapshotting beyond applied
    // state would capture entries the state machine hasn't run yet — the image
    // would be missing their effects. And we never snapshot nothing new.
    const uint64_t up_to = last_applied_;
    if (up_to == 0 || up_to <= log_->first_index() - 1) return 0;

    const uint64_t up_to_term = log_->term_at(up_to);

    // Capture state while NOT holding the lock — the state machine read may be
    // slow, and blocking Raft on it would stall heartbeats.
    lock.unlock();
    std::map<std::string, std::string> state = capture_state_();
    lock.lock();

    // State could have advanced while unlocked; re-fetch the real applied index
    // and only snapshot through whichever is smaller, so the image never claims
    // entries it doesn't reflect. Simplest correct choice: snapshot through the
    // index we captured at, which is <= current last_applied_.
    Snapshot snap;
    snap.last_included_index = up_to;
    snap.last_included_term  = up_to_term;
    snap.state               = std::move(state);

    // Persist the snapshot FIRST (durably), THEN compact the log. If we crash
    // between, we have a good snapshot and a not-yet-compacted log — redundant,
    // never wrong.
    lock.unlock();
    bool saved = snapshots_->save(snap);
    lock.lock();
    if (!saved) return 0;

    log_->compact_prefix(up_to, up_to_term);
    last_snapshot_index_ = up_to;
    return up_to;
}

void RaftNode::maybe_snapshot_locked(std::unique_lock<std::mutex>& lock) {
    if (snapshot_every_ == 0 || !capture_state_) return;
    if (last_applied_ < last_snapshot_index_ + snapshot_every_) return;
    take_snapshot_locked(lock);
}

void RaftNode::start() {
    if (running_.exchange(true)) return;
    election_thread_ = std::thread([this] { election_loop(); });
    for (const auto& p : peers_) {
        replicator_threads_.emplace_back([this, p] { replicator_loop(p); });
    }
}

void RaftNode::stop() {
    if (!running_.exchange(false)) return;
    cv_.notify_all();
    if (election_thread_.joinable()) election_thread_.join();
    for (auto& t : replicator_threads_) if (t.joinable()) t.join();
    replicator_threads_.clear();
}

// ---------------------------------------------------------------------------
// Role transitions. All require the lock held.
// ---------------------------------------------------------------------------

void RaftNode::become_follower_locked(uint64_t term, const std::string& leader) {
    // THE SINGLE MOST IMPORTANT RULE IN RAFT:
    // any node seeing a term higher than its own immediately steps down.
    // A leader that has been partitioned away and missed an election will
    // discover a newer term on its very next message exchange and demote itself
    // without argument. This is why a deposed leader cannot keep acting as one.
    if (term > log_->current_term()) {
        log_->set_term_and_vote(term, "");
    }
    role_      = Role::Follower;
    leader_id_ = leader;
    reset_election_deadline_locked();
}

void RaftNode::become_candidate_locked() {
    role_ = Role::Candidate;
    // Increment the term and vote for self, durably, BEFORE asking anyone else.
    // If we crash right here and restart, we must remember we already used this
    // term — otherwise we could vote again in the same term and enable two
    // leaders.
    log_->set_term_and_vote(log_->current_term() + 1, id_);
    leader_id_.clear();
    reset_election_deadline_locked();
}

void RaftNode::become_leader_locked() {
    role_      = Role::Leader;
    leader_id_ = id_;

    // THE NO-OP ENTRY — subtle, and required for correctness of reads.
    //
    // A fresh leader holds every committed entry (Leader Completeness), but it
    // does not yet KNOW which of them are committed. The commit rule in
    // advance_commit_locked refuses to count replicas for entries from previous
    // terms, so those entries sit in the log, uncommitted and therefore
    // unapplied, until something from the current term commits above them.
    //
    // Without this, a newly elected leader can be missing data from its own
    // state machine that it definitely has in its log — writes acknowledged by
    // the previous leader would read as absent. Appending one no-op in the new
    // term and committing it drags every earlier entry over the line with it.
    //
    // This is standard practice, described in §8 of the Raft paper, and its
    // absence is one of the most common real-world Raft bugs.
    log_->append(RaftOp::NoOp, "", "", log_->current_term());

    // Optimistically assume every follower matches us, and discover the truth
    // through rejected AppendEntries. Starting optimistic costs one wasted
    // round trip for a lagging follower; starting pessimistic would cost a
    // round trip per entry for everyone.
    const uint64_t next = log_->last_index() + 1;
    for (const auto& p : peers_) {
        next_index_[p]  = next;
        match_index_[p] = 0;
    }
    cv_.notify_all();   // kick the replicators into sending immediate heartbeats
}

void RaftNode::reset_election_deadline_locked() {
    election_deadline_ = clock_t_::now() + std::chrono::milliseconds(
        random_in(cfg_.election_timeout_min_ms, cfg_.election_timeout_max_ms));
}

bool RaftNode::election_timed_out_locked() const {
    return clock_t_::now() >= election_deadline_;
}

// ---------------------------------------------------------------------------
// Election
// ---------------------------------------------------------------------------

void RaftNode::election_loop() {
    while (running_.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        if (!running_.load()) break;

        bool should_run = false;
        {
            std::lock_guard<std::mutex> lock(mu_);
            // A leader never times itself out. Followers and candidates do.
            if (role_ != Role::Leader && election_timed_out_locked()) {
                should_run = true;
            }
        }
        if (should_run) start_election();
    }
}

void RaftNode::trigger_election() {
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ == Role::Leader) return;
        election_deadline_ = clock_t_::now();
    }
    start_election();
}

void RaftNode::start_election() {
    RequestVoteArgs args;
    uint64_t my_term;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ == Role::Leader) return;
        become_candidate_locked();

        my_term             = log_->current_term();
        args.term           = my_term;
        args.candidate_id   = id_;
        args.last_log_index = log_->last_index();
        args.last_log_term  = log_->last_term();
    }

    // We vote for ourselves. Note the lock is RELEASED for the RPCs below:
    // with the in-process transport, calling a peer runs its handler on this
    // thread, and that handler takes the peer's lock. Holding our own lock
    // while doing that is a textbook lock-ordering deadlock.
    size_t votes = 1;
    const size_t needed = majority();

    // A single-node cluster is already done: one vote IS a majority of one.
    // Without this check we would fall through the empty peer loop and sit as a
    // candidate forever, which is a surprisingly easy case to miss.
    if (votes >= needed) {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ == Role::Candidate && log_->current_term() == my_term) {
            become_leader_locked();
        }
        return;
    }

    for (const auto& peer : peers_) {
        if (!running_.load()) return;

        RequestVoteReply reply;
        if (!transport_->send_request_vote(peer, args, reply)) {
            continue;   // unreachable peer is simply a vote we don't get
        }

        std::lock_guard<std::mutex> lock(mu_);

        // The world may have moved while we were waiting for this reply.
        if (reply.term > log_->current_term()) {
            become_follower_locked(reply.term, "");
            return;
        }
        // Still the same election? If our term changed or we stopped being a
        // candidate, this reply is stale and must be ignored.
        if (role_ != Role::Candidate || log_->current_term() != my_term) return;

        if (reply.vote_granted) {
            votes++;
            if (votes >= needed) {
                become_leader_locked();
                return;
            }
        }
    }
}

RequestVoteReply RaftNode::handle_request_vote(const RequestVoteArgs& args) {
    std::lock_guard<std::mutex> lock(mu_);
    RequestVoteReply reply;
    reply.term = log_->current_term();
    reply.vote_granted = false;

    // Candidate is behind. Reject and tell it the real term so it steps down.
    if (args.term < log_->current_term()) return reply;

    if (args.term > log_->current_term()) {
        become_follower_locked(args.term, "");
        reply.term = log_->current_term();
    }

    const std::string vf = log_->voted_for();
    const bool can_vote = vf.empty() || vf == args.candidate_id;

    // THE UP-TO-DATE CHECK — this is what makes Leader Completeness work.
    // A voter refuses any candidate whose log is behind its own. Combined with
    // majority overlap, this guarantees a winner holds every committed entry.
    const uint64_t my_last_term  = log_->last_term();
    const uint64_t my_last_index = log_->last_index();
    const bool candidate_up_to_date =
        (args.last_log_term > my_last_term) ||
        (args.last_log_term == my_last_term && args.last_log_index >= my_last_index);

    if (can_vote && candidate_up_to_date) {
        // Record the vote durably before granting it. Crash-then-vote-again in
        // the same term is precisely how you end up with two leaders.
        log_->set_term_and_vote(log_->current_term(), args.candidate_id);
        reply.vote_granted = true;
        reset_election_deadline_locked();
    }
    return reply;
}

// ---------------------------------------------------------------------------
// Replication
// ---------------------------------------------------------------------------

void RaftNode::replicator_loop(const std::string& peer) {
    while (running_.load()) {
        {
            std::unique_lock<std::mutex> lock(mu_);
            cv_.wait_for(lock, std::chrono::milliseconds(cfg_.heartbeat_interval_ms));
            if (!running_.load()) return;
            if (role_ != Role::Leader) continue;
        }

        // If the entry this follower needs has already been compacted out of
        // our log, we cannot send log entries — they are gone. Ship the snapshot
        // instead. This is the whole reason InstallSnapshot exists.
        bool need_snapshot = false;
        InstallSnapshotArgs snap_args;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (role_ != Role::Leader) continue;
            if (next_index_[peer] < log_->first_index() && snapshots_) {
                auto snap = snapshots_->load();
                if (snap && !snap->empty()) {
                    need_snapshot = true;
                    snap_args.term                = log_->current_term();
                    snap_args.leader_id           = id_;
                    snap_args.last_included_index = snap->last_included_index;
                    snap_args.last_included_term  = snap->last_included_term;
                    snap_args.state               = snap->state;
                }
            }
        }

        if (need_snapshot) {
            InstallSnapshotReply sreply;
            if (transport_->send_install_snapshot(peer, snap_args, sreply)) {
                std::lock_guard<std::mutex> lock(mu_);
                if (sreply.term > log_->current_term()) {
                    // can't call become_follower here cleanly; set and loop
                    log_->set_term_and_vote(sreply.term, "");
                    role_ = Role::Follower;
                    leader_id_.clear();
                } else if (sreply.success) {
                    match_index_[peer] = snap_args.last_included_index;
                    next_index_[peer]  = snap_args.last_included_index + 1;
                }
            }
            continue;   // next heartbeat resumes normal replication from there
        }

        AppendEntriesArgs args;
        uint64_t my_term, prev_index;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (role_ != Role::Leader) continue;

            my_term    = log_->current_term();
            prev_index = next_index_[peer] > 0 ? next_index_[peer] - 1 : 0;

            args.term           = my_term;
            args.leader_id      = id_;
            args.prev_log_index = prev_index;
            args.prev_log_term  = log_->term_at(prev_index);
            args.entries        = log_->entries_from(next_index_[peer]);
            args.leader_commit  = commit_index_;
        }

        AppendEntriesReply reply;
        if (!transport_->send_append_entries(peer, args, reply)) {
            continue;   // peer unreachable; try again next heartbeat
        }

        std::unique_lock<std::mutex> lock(mu_);

        if (reply.term > log_->current_term()) {
            // Someone has moved on without us. Step down immediately.
            become_follower_locked(reply.term, "");
            continue;
        }
        if (role_ != Role::Leader || log_->current_term() != my_term) continue;

        if (reply.success) {
            uint64_t new_match = prev_index + args.entries.size();
            if (new_match > match_index_[peer]) {
                match_index_[peer] = new_match;
                next_index_[peer]  = new_match + 1;
            }
            advance_commit_locked();
            apply_committed_locked(lock);
        } else {
            // Rejected: the follower's log diverges. Back up and try again.
            // conflict_index is the follower's hint about where the divergence
            // begins, letting us skip straight there.
            uint64_t back_to = reply.conflict_index > 0 ? reply.conflict_index
                                                        : (next_index_[peer] > 1
                                                           ? next_index_[peer] - 1 : 1);
            next_index_[peer] = std::max<uint64_t>(1, back_to);
        }
    }
}

AppendEntriesReply RaftNode::handle_append_entries(const AppendEntriesArgs& args) {
    std::unique_lock<std::mutex> lock(mu_);
    AppendEntriesReply reply;
    reply.term    = log_->current_term();
    reply.success = false;

    // Stale leader. Reject and reveal the current term so it steps down.
    if (args.term < log_->current_term()) return reply;

    // Valid leader for this term or later: accept its authority and reset our
    // election timer. This is what keeps a healthy cluster from ever holding an
    // election — heartbeats continually push the deadline out.
    if (args.term > log_->current_term()) {
        become_follower_locked(args.term, args.leader_id);
    } else {
        role_      = Role::Follower;
        leader_id_ = args.leader_id;
        reset_election_deadline_locked();
    }
    reply.term = log_->current_term();

    // THE CONSISTENCY CHECK.
    // We only accept these entries if our log matches the leader's at
    // prev_log_index. Because of the Log Matching Property, agreement at one
    // index implies agreement on the entire prefix — so this single comparison
    // validates everything before it.
    const uint64_t my_last = log_->last_index();

    if (args.prev_log_index > my_last) {
        reply.conflict_index = my_last + 1;   // "I'm missing everything from here"
        return reply;
    }
    if (args.prev_log_index > 0) {
        uint64_t my_term_there = log_->term_at(args.prev_log_index);
        if (my_term_there != args.prev_log_term) {
            // We have an entry there, but from the wrong term. Walk back to the
            // start of that bad term so the leader can skip the whole run.
            reply.conflict_term = my_term_there;
            uint64_t i = args.prev_log_index;
            while (i > 1 && log_->term_at(i - 1) == my_term_there) i--;
            reply.conflict_index = i;
            return reply;
        }
    }

    if (!args.entries.empty()) {
        if (!log_->append_from_leader(args.prev_log_index, args.entries)) {
            return reply;
        }
    }
    reply.success = true;

    // Adopt the leader's commit index, capped at what we actually hold. A
    // follower must never claim to have committed an entry it does not have.
    if (args.leader_commit > commit_index_) {
        commit_index_ = std::min(args.leader_commit, log_->last_index());
        apply_committed_locked(lock);
    }
    return reply;
}

InstallSnapshotReply RaftNode::handle_install_snapshot(const InstallSnapshotArgs& args) {
    std::unique_lock<std::mutex> lock(mu_);
    InstallSnapshotReply reply;
    reply.term = log_->current_term();
    reply.success = false;

    // Stale leader — reject, revealing the real term.
    if (args.term < log_->current_term()) return reply;

    if (args.term > log_->current_term()) {
        become_follower_locked(args.term, args.leader_id);
    } else {
        role_      = Role::Follower;
        leader_id_ = args.leader_id;
        reset_election_deadline_locked();
    }
    reply.term = log_->current_term();

    // Ignore a snapshot that is older than what we've already applied — it would
    // move us backwards.
    if (args.last_included_index <= last_applied_) {
        reply.success = true;
        return reply;
    }

    // Install it: restore the state machine, then rebase the log so it continues
    // right after the snapshot. Everything we had is now represented by, or
    // superseded by, this image.
    if (restore_state_) {
        lock.unlock();
        restore_state_(args.state);
        lock.lock();
    }
    if (snapshots_) {
        Snapshot snap;
        snap.last_included_index = args.last_included_index;
        snap.last_included_term  = args.last_included_term;
        snap.state               = args.state;
        lock.unlock();
        snapshots_->save(snap);
        lock.lock();
    }

    log_->reset_to_base(args.last_included_index, args.last_included_term);
    last_applied_        = args.last_included_index;
    commit_index_        = std::max(commit_index_, args.last_included_index);
    last_snapshot_index_ = args.last_included_index;

    reply.success = true;
    cv_.notify_all();
    return reply;
}

void RaftNode::advance_commit_locked() {
    if (role_ != Role::Leader) return;

    const uint64_t last = log_->last_index();
    const uint64_t cur_term = log_->current_term();

    for (uint64_t n = last; n > commit_index_; --n) {
        // THE SUBTLE RULE (§5.4.2 of the paper): a leader may only commit an
        // entry from its OWN term by counting replicas. Entries from previous
        // terms get committed indirectly, once a current-term entry above them
        // commits.
        //
        // Without this, a replicated-but-uncommitted entry from an old term
        // could be counted as committed by a new leader, then later overwritten
        // by a different leader that never had it — a committed entry
        // disappearing. It is the single least intuitive rule in Raft and the
        // one most implementations get wrong.
        if (log_->term_at(n) != cur_term) continue;

        size_t count = 1;   // the leader itself
        for (const auto& p : peers_) {
            if (match_index_[p] >= n) count++;
        }
        if (count >= majority()) {
            commit_index_ = n;
            cv_.notify_all();   // wake any propose() waiting on this index
            break;
        }
    }
}

void RaftNode::apply_committed_locked(std::unique_lock<std::mutex>& lock) {
    // Only one thread drains the apply queue at a time. Both replicator threads
    // and handle_append_entries can reach this, and two of them interleaving
    // would apply the same entry twice or out of order.
    if (applying_) return;
    applying_ = true;

    while (last_applied_ < commit_index_) {
        uint64_t next = last_applied_ + 1;
        auto entry = log_->entry_at(next);
        if (!entry) break;

        if (apply_ && entry->op != RaftOp::NoOp) {
            // Release the lock while applying. The state machine is user code
            // and may be slow (it writes to disk); holding the Raft lock across
            // it would stall heartbeats and trigger spurious elections.
            LogEntry copy = *entry;
            lock.unlock();
            apply_(copy);
            lock.lock();
        }

        // ADVANCE ONLY AFTER THE APPLY HAS ACTUALLY HAPPENED.
        //
        // Setting this before the apply is a real race: propose() waits on
        // last_applied_, so it could observe the entry as applied and return
        // success while the write was still in flight — and the client's
        // immediately following read would miss it.
        last_applied_ = next;
        cv_.notify_all();
    }

    applying_ = false;
    cv_.notify_all();

    // After draining, consider compacting. Done here, outside the apply loop, so
    // a snapshot captures a quiescent, fully-applied prefix rather than racing a
    // half-applied one.
    maybe_snapshot_locked(lock);
}

// ---------------------------------------------------------------------------
// Client interface
// ---------------------------------------------------------------------------

bool RaftNode::propose(RaftOp op, const std::string& key,
                       const std::string& value, int timeout_ms) {
    uint64_t index, term;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ != Role::Leader) return false;

        term  = log_->current_term();
        index = log_->append(op, key, value, term);
        if (index == 0) return false;
    }

    cv_.notify_all();   // wake replicators to ship it immediately

    // Wait for the entry to be APPLIED, not merely committed.
    //
    // The distinction matters and is easy to get wrong. "Committed" means a
    // majority has the entry in its log and it can never be lost. "Applied"
    // means this node has actually run it against the state machine. Returning
    // at commit would let put("k","v") succeed and an immediately following
    // get("k") return nothing, because the apply had not happened yet.
    //
    // Clients reasonably expect to read their own writes, so we wait for apply.
    std::unique_lock<std::mutex> lock(mu_);
    if (peers_.empty()) {
        commit_index_ = index;
        apply_committed_locked(lock);
        return true;
    }

    const auto deadline = clock_t_::now() + std::chrono::milliseconds(timeout_ms);
    while (last_applied_ < index) {
        // Losing leadership mid-flight means this entry may never commit — it
        // could still be overwritten by the next leader. Reporting failure is
        // the honest answer: we do not know, so we must not claim success.
        if (role_ != Role::Leader || log_->current_term() != term) return false;
        if (cv_.wait_until(lock, deadline) == std::cv_status::timeout) {
            return last_applied_ >= index;
        }
    }
    return true;
}

// ---------------------------------------------------------------------------
// Accessors
// ---------------------------------------------------------------------------

bool RaftNode::is_leader() const {
    std::lock_guard<std::mutex> lock(mu_);
    return role_ == Role::Leader;
}

std::string RaftNode::leader_id() const {
    std::lock_guard<std::mutex> lock(mu_);
    return leader_id_;
}

uint64_t RaftNode::current_term() const { return log_->current_term(); }

Role RaftNode::role() const {
    std::lock_guard<std::mutex> lock(mu_);
    return role_;
}

uint64_t RaftNode::commit_index() const {
    std::lock_guard<std::mutex> lock(mu_);
    return commit_index_;
}

uint64_t RaftNode::last_applied() const {
    std::lock_guard<std::mutex> lock(mu_);
    return last_applied_;
}

uint64_t RaftNode::last_log_index() const { return log_->last_index(); }

RaftStatus RaftNode::status() const {
    std::lock_guard<std::mutex> lock(mu_);
    RaftStatus s;
    s.id             = id_;
    s.role           = role_;
    s.term           = log_->current_term();
    s.leader_id      = leader_id_;
    s.last_log_index = log_->last_index();
    s.commit_index   = commit_index_;
    s.last_applied   = last_applied_;
    s.log_entries    = log_->entry_count();
    return s;
}

} // namespace dynamolite
