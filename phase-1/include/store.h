#pragma once
#include "wal.h"
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace dynamolite {

struct Options {
    // fsync on every write. Default true: correctness first, then measure.
    bool sync_on_write = true;

    // Compact when the log grows past this many bytes AND is mostly dead
    // records. 0 disables automatic compaction.
    size_t compact_threshold_bytes = 4 * 1024 * 1024;

    // Only compact if at least this fraction of records are stale.
    double compact_garbage_ratio = 0.5;
};

struct Stats {
    size_t   live_keys       = 0;
    uint64_t log_records     = 0;   // records currently in the log
    size_t   log_bytes       = 0;
    uint64_t last_seq        = 0;
    uint64_t puts            = 0;   // counters since this process started
    uint64_t deletes         = 0;
    uint64_t gets            = 0;
    uint64_t compactions     = 0;
};

// A durable, crash-safe key-value store.
//
// ARCHITECTURE — this is the shape the whole project is built around:
//
//   client
//     |
//     v
//   +---------------------------------------------+
//   |  Store                                       |
//   |                                              |
//   |   1. append operation to WAL   (durable)     |
//   |   2. fsync                     (durable)     |
//   |   3. apply to in-memory table  (queryable)   |
//   |   4. return ok to client                     |
//   +---------------------------------------------+
//          |                          |
//          v                          v
//     wal.log (on disk)        std::map (in RAM)
//
// Step order is the entire point. Durability is established BEFORE the data
// becomes visible and BEFORE the client is told the write succeeded.
//
// The in-memory table is pure derived state: it holds nothing the log doesn't.
// Delete the process, replay the log, and you get the identical table back.
// That property is what makes Phase 2 possible — a follower node can rebuild
// the exact same table just by receiving and replaying the same log records.
//
// WHY std::map AND NOT unordered_map:
// std::map keeps keys in sorted order. We don't need that yet. We will need it
// badly in Phase 1, when partitions own *contiguous key ranges* and we have to
// answer "give me every key between 'dog' and 'fan'" and "split this partition
// at its midpoint." Choosing the ordered container now avoids a rewrite later.
//
// NOTE ON SCALE: this holds all values in RAM. Real storage engines keep only
// an index in memory and values on disk (Bitcask), or use a B-tree / LSM-tree
// so neither has to fit. That swap is a later phase; the log format and the
// write path above do not change when we do it.
class Store {
public:
    static std::unique_ptr<Store> open(const std::string& dir, const Options& opts = {});
    ~Store();

    Store(const Store&)            = delete;
    Store& operator=(const Store&) = delete;

    // Returns the sequence number assigned, or 0 on failure.
    // Does not return until the write is durable.
    uint64_t put(const std::string& key, const std::string& value);

    std::optional<std::string> get(const std::string& key);

    // Returns true if the key existed. The tombstone is written either way.
    bool del(const std::string& key);

    // Keys in sorted order, optionally restricted to [start, end).
    std::vector<std::string> keys(const std::string& start = "",
                                  const std::string& end   = "") const;

    // Rewrite the log with only live records. Safe to call any time.
    bool compact();

    Stats stats() const;

    // Flush and close cleanly.
    void close();

private:
    Store(std::string dir, std::unique_ptr<Wal> wal, Options opts);
    void maybe_compact();

    std::string                        dir_;
    std::unique_ptr<Wal>               wal_;
    std::map<std::string, std::string> table_;
    Options                            opts_;

    mutable std::mutex mu_;

    uint64_t log_records_ = 0;
    uint64_t puts_ = 0, deletes_ = 0, compactions_ = 0;
    mutable uint64_t gets_ = 0;
};

} // namespace dynamolite
