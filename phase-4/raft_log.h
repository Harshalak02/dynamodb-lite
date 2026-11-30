#pragma once
#include "raft_types.h"
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace dynamolite {

// The persistent state Raft requires.
//
// The paper is explicit that three things MUST be on stable storage before a
// node responds to any RPC:
//
//   currentTerm  - so a restarted node never goes backwards in time
//   votedFor     - so a restarted node never votes twice in the same term
//   log[]        - so committed entries are never lost
//
// The middle one is the least obvious and the most important. If a node votes
// for A in term 5, crashes, restarts having forgotten, and then votes for B in
// term 5, both can reach a majority and you have two leaders in one term. Every
// safety guarantee in Raft collapses from there. One integer, written to disk,
// prevents it.
//
// This class reuses the Phase 0 ideas — append-only, CRC32 per record, replay
// on open, torn tail discarded — over a format that carries `term` alongside
// each command.
class RaftLog {
public:
    static std::unique_ptr<RaftLog> open(const std::string& dir, bool sync_on_write = true);
    ~RaftLog();

    // ---- persistent vote state ----
    uint64_t    current_term() const;
    std::string voted_for() const;

    // Durable before it returns. Called on every term change and every vote.
    bool set_term_and_vote(uint64_t term, const std::string& voted_for);

    // ---- log access ----
    // Indices are 1-based. Index 0 is the "before the beginning" sentinel and
    // always has term 0, which makes the very first AppendEntries consistency
    // check work without a special case.
    uint64_t last_index() const;
    uint64_t last_term() const;

    // Term of the entry at `index`, or 0 for index 0 / out of range.
    uint64_t term_at(uint64_t index) const;

    std::optional<LogEntry> entry_at(uint64_t index) const;

    // Entries from `from` to the end. Used to build AppendEntries payloads.
    std::vector<LogEntry> entries_from(uint64_t from, size_t max_count = 256) const;

    // Append entries the leader created. Returns the new last index.
    uint64_t append(RaftOp op, const std::string& key, const std::string& value,
                    uint64_t term);

    // Append entries received from a leader, overwriting anything that conflicts.
    //
    // OVERWRITING IS NOT DATA LOSS — it is the mechanism by which Raft resolves
    // a split brain. If a deposed leader accepted entries that never reached a
    // majority, those entries were never committed and were never acknowledged
    // to any client. The new leader's log is authoritative, and the follower
    // discards its divergent suffix. test_split_brain_resolves watches exactly
    // this happen.
    bool append_from_leader(uint64_t prev_index, const std::vector<LogEntry>& entries);

    // Delete `index` and everything after it.
    bool truncate_from(uint64_t index);

    size_t entry_count() const;

    // ---- snapshot support (new in Phase 3) ----
    //
    // After a snapshot captures everything through `up_to_index`, those entries
    // are dead weight. This discards the PREFIX of the log — entries at or
    // before up_to_index — keeping only what came after. `up_to_term` is the
    // term of that last discarded entry, retained as the new "before the
    // beginning" marker so the consistency check for the first surviving entry
    // still works.
    //
    // This is the inverse of truncate_from, which drops a suffix. Prefix
    // truncation is what actually reclaims space, because the oldest entries
    // are the ones a snapshot has made redundant.
    bool compact_prefix(uint64_t up_to_index, uint64_t up_to_term);

    // The lowest index still physically present. 0 if nothing has been
    // compacted away; otherwise one past the last snapshotted index. A leader
    // asks this to decide whether a lagging follower needs the log (cheap) or
    // the whole snapshot (expensive) — if the follower needs an entry we no
    // longer have, only the snapshot can catch it up.
    uint64_t first_index() const;

    // The term of the last entry folded into a snapshot (i.e. the entry just
    // before first_index). This is the "previous term" for the first live
    // entry's consistency check.
    uint64_t base_term() const;

    // Replace the entire log with an empty one based at (index, term). Used
    // when a follower installs a snapshot from the leader that is newer than
    // anything in its own log — there is nothing left to keep.
    bool reset_to_base(uint64_t index, uint64_t term);

private:
    RaftLog(std::string dir, bool sync_on_write);
    bool load_state();
    bool save_state_locked();
    bool save_meta_locked();
    bool load_meta();
    bool load_log();
    bool rewrite_log_locked();
    bool append_record_locked(const LogEntry& e);

    // Translate a 1-based log index into a position in entries_, accounting for
    // however much prefix has been compacted away. Returns SIZE_MAX if the
    // index has been snapshotted out or does not exist.
    size_t pos_of(uint64_t index) const;

    std::string dir_;
    std::string log_path_;
    std::string state_path_;
    std::string meta_path_;
    bool        sync_on_write_ = true;
    int         fd_ = -1;

    mutable std::mutex mu_;

    uint64_t    current_term_ = 0;
    std::string voted_for_;

    // The in-memory log. entries_[0] corresponds to log index base_index_ + 1.
    // When nothing has been compacted, base_index_ is 0 and this behaves
    // exactly as in Phase 2 — index i lives at entries_[i-1].
    std::vector<LogEntry> entries_;

    // The last index/term folded into a snapshot. Everything at or before
    // base_index_ has been compacted away and lives only in the snapshot file.
    uint64_t base_index_ = 0;
    uint64_t base_term_  = 0;
};

} // namespace dynamolite
