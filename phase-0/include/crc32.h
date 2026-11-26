#pragma once
#include <cstdint>
#include <cstddef>
#include <string>

namespace dynamolite {

// Standard CRC-32 (IEEE 802.3, polynomial 0xEDB88320).
//
// Why we need this at all: bits flip. They flip on the wire, they flip in RAM,
// and they flip on disk. A record can come back from disk "successfully" and be
// silently wrong. The DynamoDB paper calls these "silent data errors" and
// checksums every layer of the request path to catch them.
//
// A checksum can only DETECT corruption, not fix it. Detection is still the
// whole game: once we have replicas (Phase 2), a node that detects its own
// corrupt record can go fetch a clean copy from a peer.
uint32_t crc32(const void* data, size_t len);
uint32_t crc32(const std::string& s);

} // namespace dynamolite
