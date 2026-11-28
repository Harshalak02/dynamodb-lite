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

private:
    RaftLog(std::string dir, bool sync_on_write);
    bool load_state();
    bool save_state_locked();
    bool load_log();
    bool rewrite_log_locked();
    bool append_record_locked(const LogEntry& e);

    std::string dir_;
    std::string log_path_;
    std::string state_path_;
    bool        sync_on_write_ = true;
    int         fd_ = -1;

    mutable std::mutex mu_;

    uint64_t    current_term_ = 0;
    std::string voted_for_;

    // The whole log is kept in memory as well as on disk. Fine for this scale;
    // a production system pages it. Snapshotting (Phase 3) is what keeps this
    // from growing without bound.
    std::vector<LogEntry> entries_;
};

} // namespace dynamolite
