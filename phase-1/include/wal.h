#pragma once
#include "record.h"
#include <functional>
#include <memory>
#include <string>

namespace dynamolite {

struct ReplayStats {
    uint64_t records_applied = 0;
    uint64_t last_seq        = 0;
    size_t   bytes_read      = 0;
    bool     truncated_tail  = false;  // we found a partial record at the end
    bool     found_corruption = false; // we found a BAD record, not just a short one
};

// An append-only write-ahead log.
//
// THE CENTRAL IDEA OF THIS WHOLE FILE:
// Before we touch the in-memory data structure, we write the operation to disk
// and (optionally) force it to the physical platter. Only then do we tell the
// client "ok". If the process dies one instruction later, the operation is
// recoverable, because it is already on disk.
//
// The inverse ordering — update memory first, log later — would let us
// acknowledge a write that then vanishes in a crash. That is the single worst
// bug class a storage system can have: a "lost acknowledged write."
//
// Why append-only?
//   1. Sequential writes are dramatically faster than random writes, on both
//      spinning disks (no seek) and SSDs (no read-modify-write of a flash page).
//   2. We never mutate existing bytes, so a crash can only ever damage the TAIL
//      of the file. Everything before the tail is, by construction, intact.
//      That property is what makes recovery tractable.
class Wal {
public:
    // sync_on_write=true  -> fsync() after every append. Slow, maximally durable.
    // sync_on_write=false -> rely on the OS page cache. Fast, loses recent
    //                        writes if the MACHINE loses power (a process crash
    //                        is still survivable, since the kernel holds the data).
    static std::unique_ptr<Wal> open(const std::string& path, bool sync_on_write);
    ~Wal();

    Wal(const Wal&)            = delete;
    Wal& operator=(const Wal&) = delete;

    // Read the log from the beginning, invoking `apply` for each valid record
    // in the order it was written. Must be called before the first append().
    //
    // If a partial record is found at the tail (normal after a crash), the file
    // is TRUNCATED at that point. We refuse to keep half an operation around:
    // it was never acknowledged to a client, so discarding it is correct, and
    // leaving it would corrupt the next append.
    ReplayStats replay(const std::function<void(const Record&)>& apply);

    // Append one record and return the sequence number assigned to it.
    // Returns 0 on failure.
    uint64_t append(Op op, const std::string& key, const std::string& value);

    // Force any buffered data to stable storage.
    bool sync();

    uint64_t last_seq() const { return last_seq_; }
    size_t   size_bytes() const { return size_bytes_; }
    const std::string& path() const { return path_; }

    // Atomically swap this log's contents for a new set of records.
    // Used by compaction: write a fresh log containing only live keys to a
    // temp file, fsync it, then rename() it over the old one. rename() within
    // a filesystem is atomic, so a crash leaves us with either the entirely-old
    // log or the entirely-new one, never a mixture.
    bool replace_with(const std::vector<Record>& records);

private:
    Wal(int fd, std::string path, bool sync_on_write);

    int         fd_            = -1;
    std::string path_;
    bool        sync_on_write_ = true;
    uint64_t    last_seq_      = 0;
    size_t      size_bytes_    = 0;
    bool        replayed_      = false;
};

} // namespace dynamolite
