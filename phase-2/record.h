#pragma once
#include <cstdint>
#include <string>
#include <vector>

namespace dynamolite {

// The two things a client can do that change state.
// DELETE is stored as a real record (a "tombstone"), NOT as an erasure.
// Why: the log is append-only. We can't reach back and scribble out an old
// PUT. So we append a marker that says "as of sequence N, this key is gone."
// Replay applies records in order, so the tombstone wins over the earlier PUT.
enum class Op : uint8_t {
    Put    = 0,
    Delete = 1,
};

// One durable log entry.
//
// On-disk layout (little-endian, packed, no padding):
//
//   offset  size  field
//   ------  ----  -----------------------------------------------------
//   0       4     crc32     checksum of every byte AFTER this field
//   4       8     seq       sequence number / LSN, monotonically increasing
//   12      1     op        Put or Delete
//   13      4     key_len
//   17      4     val_len   always 0 for Delete
//   21      N     key bytes
//   21+N    M     value bytes
//
// Total = 21 + key_len + val_len bytes.
//
// The `seq` field is not strictly needed for a single node — we could infer
// order from file position. It is here because Phase 2 needs it: when this log
// becomes a *replicated* log, followers must be able to say "I have everything
// up to seq 4712" and leaders must be able to ship "everything after 4712".
// Adding it now costs 8 bytes and saves a painful format migration later.
struct Record {
    uint64_t    seq = 0;
    Op          op  = Op::Put;
    std::string key;
    std::string value;

    // Bytes this record occupies on disk.
    size_t encoded_size() const {
        return kHeaderSize + key.size() + value.size();
    }

    static constexpr size_t kHeaderSize = 4 + 8 + 1 + 4 + 4; // = 21
};

// Serialize a record into a byte buffer, computing and prefixing the checksum.
std::vector<uint8_t> encode(const Record& rec);

// Result of trying to read one record from a buffer.
enum class DecodeStatus {
    Ok,           // clean record, `out` is populated
    Truncated,    // buffer ended mid-record — expected at the tail after a crash
    BadChecksum,  // bytes present but corrupt — real damage
};

// Attempt to decode one record starting at `buf + offset`.
// On Ok, `consumed` is set to the number of bytes the record occupied.
DecodeStatus decode(const uint8_t* buf, size_t len, size_t offset,
                    Record& out, size_t& consumed);

} // namespace dynamolite
