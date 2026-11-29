#include "snapshot.h"
#include "crc32.h"

#include <fcntl.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <sstream>
#include <vector>

namespace dynamolite {
namespace {

template <typename T>
void put_le(std::vector<uint8_t>& out, T v) {
    for (size_t i = 0; i < sizeof(T); ++i)
        out.push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xFF));
}

template <typename T>
T get_le(const uint8_t* p) {
    T v = 0;
    for (size_t i = 0; i < sizeof(T); ++i)
        v |= static_cast<T>(p[i]) << (8 * i);
    return v;
}

bool write_all(int fd, const uint8_t* d, size_t n) {
    size_t w = 0;
    while (w < n) {
        ssize_t r = ::write(fd, d + w, n - w);
        if (r < 0) { if (errno == EINTR) continue; return false; }
        w += static_cast<size_t>(r);
    }
    return true;
}

} // namespace

SnapshotStore::SnapshotStore(std::string path) : path_(std::move(path)) {}

bool SnapshotStore::exists() const {
    std::ifstream in(path_, std::ios::binary);
    return in.good();
}

bool SnapshotStore::save(const Snapshot& snap) {
    // Binary layout, all little-endian:
    //   [crc32 of everything after it]
    //   [last_included_index][last_included_term][entry_count]
    //   repeated: [keylen][key][vallen][value]
    //
    // The whole body is checksummed. A snapshot that fails its checksum on
    // load is treated as absent rather than trusted — better to replay the log
    // from an older snapshot than to install corrupt state.
    std::vector<uint8_t> body;
    put_le<uint64_t>(body, snap.last_included_index);
    put_le<uint64_t>(body, snap.last_included_term);
    put_le<uint64_t>(body, static_cast<uint64_t>(snap.state.size()));

    for (const auto& [k, v] : snap.state) {
        put_le<uint32_t>(body, static_cast<uint32_t>(k.size()));
        body.insert(body.end(), k.begin(), k.end());
        put_le<uint32_t>(body, static_cast<uint32_t>(v.size()));
        body.insert(body.end(), v.begin(), v.end());
    }

    std::vector<uint8_t> out;
    put_le<uint32_t>(out, crc32(body.data(), body.size()));
    out.insert(out.end(), body.begin(), body.end());

    const std::string tmp = path_ + ".tmp";
    int fd = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return false;

    if (!write_all(fd, out.data(), out.size())) {
        ::close(fd);
        ::unlink(tmp.c_str());
        return false;
    }
    // Durable before the rename publishes it.
    if (::fsync(fd) != 0) { ::close(fd); ::unlink(tmp.c_str()); return false; }
    ::close(fd);

    if (::rename(tmp.c_str(), path_.c_str()) != 0) {
        ::unlink(tmp.c_str());
        return false;
    }
    return true;
}

std::optional<Snapshot> SnapshotStore::load() const {
    std::ifstream in(path_, std::ios::binary);
    if (!in) return std::nullopt;

    std::vector<uint8_t> buf((std::istreambuf_iterator<char>(in)),
                             std::istreambuf_iterator<char>());
    if (buf.size() < 4 + 24) return std::nullopt;

    const uint32_t stored_crc = get_le<uint32_t>(buf.data());
    const uint8_t* body = buf.data() + 4;
    const size_t body_len = buf.size() - 4;

    if (crc32(body, body_len) != stored_crc) {
        // Corrupt snapshot — refuse it rather than install wrong state.
        return std::nullopt;
    }

    Snapshot snap;
    snap.last_included_index = get_le<uint64_t>(body);
    snap.last_included_term  = get_le<uint64_t>(body + 8);
    uint64_t count           = get_le<uint64_t>(body + 16);

    size_t off = 24;
    for (uint64_t i = 0; i < count; ++i) {
        if (off + 4 > body_len) return std::nullopt;
        uint32_t klen = get_le<uint32_t>(body + off); off += 4;
        if (off + klen > body_len) return std::nullopt;
        std::string key(reinterpret_cast<const char*>(body + off), klen); off += klen;

        if (off + 4 > body_len) return std::nullopt;
        uint32_t vlen = get_le<uint32_t>(body + off); off += 4;
        if (off + vlen > body_len) return std::nullopt;
        std::string val(reinterpret_cast<const char*>(body + off), vlen); off += vlen;

        snap.state[key] = val;
    }

    return snap;
}

} // namespace dynamolite
