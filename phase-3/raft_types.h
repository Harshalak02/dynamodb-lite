#pragma once
#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace dynamolite {

// What a node currently believes it is.
//
// Every node is a Follower by default and stays one as long as it keeps hearing
// from a leader. Silence is the only trigger for change: no heartbeat for long
// enough and a follower promotes itself to Candidate and calls an election.
// There is no external coordinator deciding who leads — the cluster decides.
enum class Role { Follower, Candidate, Leader };

const char* role_name(Role r);

enum class RaftOp : uint8_t { Put = 0, Delete = 1, NoOp = 2 };

// One command in the replicated log.
//
// TERM AND INDEX TOGETHER IDENTIFY AN ENTRY UNIQUELY, and that pair is the
// foundation of Raft's safety argument:
//
//   "If two logs contain an entry with the same index and term, then the logs
//    are identical in all entries up through that index."
//
// This is the Log Matching Property. It means a follower only has to check ONE
// entry to know its whole prefix agrees with the leader's — which is why
// AppendEntries carries prevLogIndex/prevLogTerm and nothing more.
struct LogEntry {
    uint64_t    term  = 0;   // the term in which the leader created this entry
    uint64_t    index = 0;   // position in the log, starting at 1
    RaftOp      op    = RaftOp::Put;
    std::string key;
    std::string value;
};

// ---------------------------------------------------------------------------
// RPCs. Raft needs exactly two.
// ---------------------------------------------------------------------------

// "Vote for me." Sent by a candidate to every peer.
struct RequestVoteArgs {
    uint64_t    term = 0;          // candidate's term
    std::string candidate_id;
    uint64_t    last_log_index = 0;  // candidate's last log entry...
    uint64_t    last_log_term  = 0;  // ...so voters can refuse a stale candidate
};

struct RequestVoteReply {
    uint64_t term = 0;             // voter's term, so a stale candidate learns it lost
    bool     vote_granted = false;
};

// "Here are new entries" — and, with an empty entries list, "I'm still alive."
// Raft deliberately uses one RPC for both. A heartbeat is just an AppendEntries
// that happens to carry nothing, which means every heartbeat also carries the
// consistency check and the commit index for free.
struct AppendEntriesArgs {
    uint64_t    term = 0;
    std::string leader_id;
    uint64_t    prev_log_index = 0;  // index of the entry immediately before `entries`
    uint64_t    prev_log_term  = 0;  // and its term — the consistency check
    std::vector<LogEntry> entries;
    uint64_t    leader_commit = 0;   // how far the leader has committed
};

struct AppendEntriesReply {
    uint64_t term = 0;
    bool     success = false;

    // Optimization from §5.3 of the Raft paper. On rejection, the follower says
    // where it thinks the divergence starts, so the leader can jump straight
    // there instead of walking backwards one index per round trip. With a
    // follower 10,000 entries behind, this is the difference between one round
    // trip and ten thousand.
    uint64_t conflict_index = 0;
    uint64_t conflict_term  = 0;
};

// InstallSnapshot (new in Phase 3). Sent when a follower has fallen so far
// behind that the entries it needs have already been compacted out of the
// leader's log — they exist only inside the leader's snapshot now. The leader
// can no longer send those entries, so it ships the whole snapshot instead, and
// the follower installs it wholesale and resumes from there.
//
// Real Raft chunks a large snapshot across many RPCs (§7). We send it in one
// message: our state machines are small, and the chunking is mechanical detail
// that would obscure the actual idea — "when the log can't catch you up, the
// snapshot does."
struct InstallSnapshotArgs {
    uint64_t    term = 0;
    std::string leader_id;
    uint64_t    last_included_index = 0;
    uint64_t    last_included_term  = 0;
    std::map<std::string, std::string> state;   // the full state machine image
};

struct InstallSnapshotReply {
    uint64_t term = 0;
    bool     success = false;
};

} // namespace dynamolite
