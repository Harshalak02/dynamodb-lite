#include "record.h"
#include "crc32.h"
#include <cstring>

namespace dynamolite {
namespace {

// Little-endian integer helpers. We write integers byte-by-byte rather than
// memcpy'ing the raw struct so the file format does not depend on the compiler's
// struct padding or the machine's endianness. A log written on one machine must
// be readable on another — that matters the moment we start shipping log entries
// between nodes.
template <typename T>
void put_le(std::vector<uint8_t>& out, T v) {
    for (size_t i = 0; i < sizeof(T); ++i) {
        out.push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xFF));
    }
}

template <typename T>
T get_le(const uint8_t* p) {
    T v = 0;
    for (size_t i = 0; i < sizeof(T); ++i) {
        v |= static_cast<T>(p[i]) << (8 * i);
    }
    return v;
}

} // namespace

std::vector<uint8_t> encode(const Record& rec) {
    std::vector<uint8_t> body;
    body.reserve(rec.encoded_size());

    // Everything the checksum covers goes into `body` first.
    put_le<uint64_t>(body, rec.seq);
    body.push_back(static_cast<uint8_t>(rec.op));
    put_le<uint32_t>(body, static_cast<uint32_t>(rec.key.size()));
    put_le<uint32_t>(body, static_cast<uint32_t>(rec.value.size()));
    body.insert(body.end(), rec.key.begin(), rec.key.end());
    body.insert(body.end(), rec.value.begin(), rec.value.end());

    const uint32_t sum = crc32(body.data(), body.size());

    std::vector<uint8_t> out;
    out.reserve(4 + body.size());
    put_le<uint32_t>(out, sum);
    out.insert(out.end(), body.begin(), body.end());
    return out;
}

DecodeStatus decode(const uint8_t* buf, size_t len, size_t offset,
                    Record& out, size_t& consumed) {
    // Not even a full header present.
    if (offset + Record::kHeaderSize > len) return DecodeStatus::Truncated;

    const uint8_t* p = buf + offset;

    const uint32_t stored_crc = get_le<uint32_t>(p);
    const uint64_t seq        = get_le<uint64_t>(p + 4);
    const uint8_t  op_raw     = p[12];
    const uint32_t key_len    = get_le<uint32_t>(p + 13);
    const uint32_t val_len    = get_le<uint32_t>(p + 17);

    const size_t total = Record::kHeaderSize + key_len + val_len;

    // Length fields themselves could be garbage from a torn write, which would
    // make `total` absurd. Bounds-check before trusting them.
    if (offset + total > len) return DecodeStatus::Truncated;

    // Recompute the checksum over the same bytes encode() covered:
    // everything after the 4-byte crc field.
    const uint32_t actual_crc = crc32(p + 4, total - 4);
    if (actual_crc != stored_crc) return DecodeStatus::BadChecksum;

    if (op_raw > static_cast<uint8_t>(Op::Delete)) return DecodeStatus::BadChecksum;

    out.seq   = seq;
    out.op    = static_cast<Op>(op_raw);
    out.key.assign(reinterpret_cast<const char*>(p + Record::kHeaderSize), key_len);
    out.value.assign(reinterpret_cast<const char*>(p + Record::kHeaderSize + key_len), val_len);

    consumed = total;
    return DecodeStatus::Ok;
}

} // namespace dynamolite
