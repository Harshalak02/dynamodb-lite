#pragma once
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>

namespace dynamolite {

// A point-in-time image of a state machine, plus the log position it covers.
//
// WHY SNAPSHOTS EXIST AT ALL:
// Without them the Raft log grows forever. Every put, every delete, every
// overwrite stays in the log until the end of time, because replay has to see
// all of it to reconstruct state. A key written a million times leaves a
// million log entries for one live value. Recovery has to chew through every
// one on startup, and a new replica has to be shipped every one to catch up.
//
// A snapshot breaks that. It captures "here is the entire state as of log index
// N", after which every entry at or before N is dead weight and can be thrown
// away. This is the Raft paper's answer to log compaction (§7), and it is the
// exact same problem Phase 0's WAL compaction solved — one layer up.
//
// last_included_index / last_included_term are the hinge. They record the last
// log entry folded INTO this snapshot. After installing it, a node's log
// effectively begins at last_included_index + 1, and the consistency check for
// the first live entry uses last_included_term as its "previous term". Getting
// this pair wrong is how you corrupt a log during compaction.
struct Snapshot {
    uint64_t last_included_index = 0;
    uint64_t last_included_term  = 0;

    // The full materialized state. For our KV store this is simply every live
    // key and its value — which is why the state machine must be able to hand
    // over a complete, consistent copy of itself on demand.
    std::map<std::string, std::string> state;

    bool empty() const { return last_included_index == 0 && state.empty(); }
};

// Persists and loads snapshots atomically.
//
// Atomicity matters here more than almost anywhere else. A half-written
// snapshot that gets loaded on restart is a corrupt state machine — silently
// wrong data, the worst outcome. So the same discipline as everywhere else in
// this project applies: write to a temp file, fsync, rename. A crash leaves
// either the whole old snapshot or the whole new one, never a mixture.
class SnapshotStore {
public:
    explicit SnapshotStore(std::string path);

    // Returns the stored snapshot, or nullopt if none exists yet.
    std::optional<Snapshot> load() const;

    // Durable before it returns.
    bool save(const Snapshot& snap);

    bool exists() const;

private:
    std::string path_;
};

} // namespace dynamolite
