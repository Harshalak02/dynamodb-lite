#include "crc32.h"
#include <array>

namespace dynamolite {
namespace {

// Build the 256-entry lookup table once, at first use.
// Table-driven CRC processes a whole byte per step instead of a bit per step.
std::array<uint32_t, 256> build_table() {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        }
        table[i] = c;
    }
    return table;
}

const std::array<uint32_t, 256>& table() {
    static const std::array<uint32_t, 256> t = build_table();
    return t;
}

} // namespace

uint32_t crc32(const void* data, size_t len) {
    const auto& t = table();
    const auto* p = static_cast<const uint8_t*>(data);
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i) {
        c = t[(c ^ p[i]) & 0xFF] ^ (c >> 8);
    }
    return c ^ 0xFFFFFFFFu;
}

uint32_t crc32(const std::string& s) {
    return crc32(s.data(), s.size());
}

} // namespace dynamolite
