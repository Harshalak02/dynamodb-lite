// Phase 0 test suite.
//
// The interesting tests here are not "does put/get work". They are:
//   - does a torn write at the tail get discarded safely?
//   - does mid-file corruption get caught rather than silently served?
//   - does compaction preserve exactly the live key set?
// Those are the properties a storage engine actually has to hold.

#include "store.h"
#include "wal.h"
#include "record.h"
#include "crc32.h"

#include <fcntl.h>
#include <unistd.h>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

using namespace dynamolite;

namespace {

int  g_passed = 0;
int  g_failed = 0;

#define CHECK(cond, msg)                                                      \
    do {                                                                      \
        if (cond) { g_passed++; }                                             \
        else {                                                                \
            g_failed++;                                                       \
            std::cout << "  FAIL: " << (msg)                                  \
                      << "  [" << __FILE__ << ":" << __LINE__ << "]\n";       \
        }                                                                     \
    } while (0)

void rm_rf(const std::string& dir) {
    std::string cmd = "rm -rf '" + dir + "'";
    if (std::system(cmd.c_str()) != 0) { /* ignore */ }
}

void banner(const char* name) {
    std::cout << "\n=== " << name << " ===\n";
}

// ---------------------------------------------------------------------------

void test_basic_operations() {
    banner("basic put / get / del");
    const std::string dir = "/tmp/dl_test_basic";
    rm_rf(dir);

    auto store = Store::open(dir);
    CHECK(store != nullptr, "store opened");

    CHECK(store->put("apple", "red") == 1, "first put gets seq 1");
    CHECK(store->put("banana", "yellow") == 2, "second put gets seq 2");

    auto v = store->get("apple");
    CHECK(v.has_value() && *v == "red", "get returns stored value");

    CHECK(!store->get("nonexistent").has_value(), "missing key returns nullopt");

    // Overwrite
    store->put("apple", "green");
    v = store->get("apple");
    CHECK(v.has_value() && *v == "green", "overwrite wins");

    CHECK(store->del("apple") == true, "delete of existing key reports true");
    CHECK(!store->get("apple").has_value(), "deleted key is gone");
    CHECK(store->del("apple") == false, "second delete reports false");

    // Empty values are legal and distinct from absence.
    store->put("empty", "");
    auto e = store->get("empty");
    CHECK(e.has_value() && e->empty(), "empty value is stored, not treated as absent");

    rm_rf(dir);
}

void test_recovery_after_clean_close() {
    banner("recovery after clean close");
    const std::string dir = "/tmp/dl_test_recover";
    rm_rf(dir);

    {
        auto store = Store::open(dir);
        for (int i = 0; i < 100; ++i) {
            store->put("key" + std::to_string(i), "value" + std::to_string(i));
        }
        store->del("key50");
        store->put("key10", "overwritten");
        store->close();
    }

    {
        auto store = Store::open(dir);
        CHECK(store->stats().live_keys == 99, "99 live keys after one delete");

        auto v = store->get("key10");
        CHECK(v.has_value() && *v == "overwritten",
              "overwrite survived restart (later record wins on replay)");

        CHECK(!store->get("key50").has_value(),
              "tombstone survived restart (delete is not forgotten)");

        auto v0 = store->get("key0");
        CHECK(v0.has_value() && *v0 == "value0", "untouched key survived");
    }

    rm_rf(dir);
}

void test_torn_write_at_tail() {
    banner("torn write at tail (simulated crash mid-append)");
    const std::string dir = "/tmp/dl_test_torn";
    rm_rf(dir);

    {
        auto store = Store::open(dir);
        for (int i = 0; i < 10; ++i) {
            store->put("k" + std::to_string(i), "v" + std::to_string(i));
        }
        store->close();
    }

    // Simulate a process that died partway through writing record 11:
    // append a few bytes of a record that never got finished.
    {
        int fd = ::open((dir + "/wal.log").c_str(), O_WRONLY | O_APPEND);
        assert(fd >= 0);
        const char junk[] = "\x01\x02\x03\x04\x05\x06\x07";
        ssize_t n = ::write(fd, junk, sizeof(junk) - 1);
        (void)n;
        ::fsync(fd);
        ::close(fd);
    }

    {
        auto store = Store::open(dir);
        CHECK(store->stats().live_keys == 10,
              "all 10 committed keys recovered despite trailing garbage");

        // The store must still be writable: the bad tail should have been
        // truncated, not left in place to poison future appends.
        uint64_t seq = store->put("after_crash", "works");
        CHECK(seq != 0, "store accepts new writes after recovering from torn tail");
        store->close();
    }

    {
        auto store = Store::open(dir);
        auto v = store->get("after_crash");
        CHECK(v.has_value() && *v == "works",
              "post-recovery write is itself durable");
        CHECK(store->stats().live_keys == 11, "11 keys after the extra write");
    }

    rm_rf(dir);
}

void test_corruption_detected() {
    banner("bit-flip in the middle of the log is caught");
    const std::string dir = "/tmp/dl_test_corrupt";
    rm_rf(dir);

    {
        auto store = Store::open(dir);
        for (int i = 0; i < 20; ++i) {
            store->put("key" + std::to_string(i), "value" + std::to_string(i));
        }
        store->close();
    }

    // Flip one bit deep inside the file — the kind of thing a failing disk or
    // bad RAM does. Without checksums this would be served to a client as if
    // it were real data.
    {
        int fd = ::open((dir + "/wal.log").c_str(), O_RDWR);
        assert(fd >= 0);
        off_t pos = 300;
        uint8_t b = 0;
        ssize_t r = ::pread(fd, &b, 1, pos); (void)r;
        b ^= 0x40;
        ssize_t w = ::pwrite(fd, &b, 1, pos); (void)w;
        ::fsync(fd);
        ::close(fd);
    }

    {
        auto store = Store::open(dir);
        // The store must NOT report all 20 keys as if nothing happened.
        // It stops at the damaged record rather than serving corrupt data.
        CHECK(store->stats().live_keys < 20,
              "replay halted at the corrupt record instead of trusting it");
        CHECK(store->stats().live_keys > 0,
              "records before the damage were still recovered");
        std::cout << "  (recovered " << store->stats().live_keys
                  << "/20 keys before hitting the bad checksum — this is the "
                     "correct, honest outcome for a single node)\n";
    }

    rm_rf(dir);
}

void test_compaction() {
    banner("compaction");
    const std::string dir = "/tmp/dl_test_compact";
    rm_rf(dir);

    auto store = Store::open(dir);

    // Write the same 10 keys 50 times each. 500 records, 10 live keys.
    for (int round = 0; round < 50; ++round) {
        for (int i = 0; i < 10; ++i) {
            store->put("key" + std::to_string(i),
                       "round" + std::to_string(round));
        }
    }

    size_t before_bytes   = store->stats().log_bytes;
    uint64_t before_recs  = store->stats().log_records;
    CHECK(before_recs == 500, "500 records written");
    CHECK(store->stats().live_keys == 10, "only 10 keys are live");

    CHECK(store->compact(), "compaction succeeded");

    CHECK(store->stats().log_records == 10, "log now holds 10 records");
    CHECK(store->stats().log_bytes < before_bytes, "log shrank");
    std::cout << "  " << before_bytes << " -> " << store->stats().log_bytes
              << " bytes (" << before_recs << " -> "
              << store->stats().log_records << " records)\n";

    // Values must be the final ones, not some earlier round.
    auto v = store->get("key5");
    CHECK(v.has_value() && *v == "round49", "compaction kept the newest value");
    store->close();

    // And the compacted log must still replay correctly.
    {
        auto reopened = Store::open(dir);
        CHECK(reopened->stats().live_keys == 10, "compacted log replays to 10 keys");
        auto v2 = reopened->get("key5");
        CHECK(v2.has_value() && *v2 == "round49", "values intact after restart");
    }

    rm_rf(dir);
}

void test_range_scan() {
    banner("ordered keys and range scan");
    const std::string dir = "/tmp/dl_test_range";
    rm_rf(dir);

    auto store = Store::open(dir);
    for (const char* k : {"dog", "apple", "fan", "banana", "elephant",
                          "cat", "house", "grapes"}) {
        store->put(k, "x");
    }

    auto all = store->keys();
    CHECK(all.size() == 8, "8 keys");
    CHECK(all[0] == "apple" && all[7] == "house", "keys come back sorted");

    // This is the operation Phase 1 partitioning is built on: given a key
    // range, hand me exactly the keys that a partition would own.
    auto range = store->keys("cat", "fan");
    CHECK(range.size() == 3, "range [cat, fan) holds 3 keys");
    CHECK(range[0] == "cat" && range[1] == "dog" && range[2] == "elephant",
          "range contents are correct and start-inclusive / end-exclusive");

    rm_rf(dir);
}

void test_concurrent_writers() {
    banner("concurrent writers");
    const std::string dir = "/tmp/dl_test_concurrent";
    rm_rf(dir);

    {
        auto store = Store::open(dir);

        const int kThreads = 8;
        const int kPerThread = 200;
        std::vector<std::thread> threads;

        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&store, t, kPerThread] {
                for (int i = 0; i < kPerThread; ++i) {
                    store->put("t" + std::to_string(t) + ":k" + std::to_string(i),
                               "v" + std::to_string(i));
                }
            });
        }
        for (auto& th : threads) th.join();

        CHECK(store->stats().live_keys == kThreads * kPerThread,
              "every concurrent write landed exactly once");
        CHECK(store->stats().last_seq == kThreads * kPerThread,
              "sequence numbers are dense with no gaps or duplicates");
        store->close();
    }

    {
        // The real test: does the log survive interleaved appends? If the mutex
        // were missing, records would interleave mid-write and replay would
        // fail on a checksum.
        auto store = Store::open(dir);
        CHECK(store->stats().live_keys == 1600,
              "concurrently-written log replays cleanly");
    }

    rm_rf(dir);
}

void test_crc_sanity() {
    banner("checksum sanity");
    CHECK(crc32("") == 0x00000000u, "crc of empty string is 0");
    CHECK(crc32("123456789") == 0xCBF43926u,
          "crc of '123456789' matches the standard CRC-32 check value");
    CHECK(crc32("hello") != crc32("hellp"), "one changed byte changes the crc");
}

void test_record_roundtrip() {
    banner("record encode / decode round trip");
    Record in;
    in.seq = 42;
    in.op = Op::Put;
    in.key = "some:key";
    in.value = std::string("binary\0value", 12);  // embedded NUL must survive

    auto bytes = encode(in);
    CHECK(bytes.size() == in.encoded_size(), "encoded size matches prediction");

    Record out;
    size_t consumed = 0;
    auto st = decode(bytes.data(), bytes.size(), 0, out, consumed);

    CHECK(st == DecodeStatus::Ok, "decodes cleanly");
    CHECK(consumed == bytes.size(), "consumed the whole record");
    CHECK(out.seq == 42, "seq round-trips");
    CHECK(out.key == in.key, "key round-trips");
    CHECK(out.value == in.value, "value round-trips including embedded NUL");

    // Truncated input
    Record t;
    size_t c = 0;
    CHECK(decode(bytes.data(), bytes.size() - 3, 0, t, c) == DecodeStatus::Truncated,
          "short buffer reports Truncated, not garbage");

    // Corruption inside the key/value payload -> caught by the checksum.
    auto bad_payload = bytes;
    bad_payload[Record::kHeaderSize + 2] ^= 0xFF;
    CHECK(decode(bad_payload.data(), bad_payload.size(), 0, t, c)
              == DecodeStatus::BadChecksum,
          "flipped payload byte reports BadChecksum");

    // Corruption in a LENGTH field is caught earlier, by the bounds check,
    // before the checksum is ever computed. This ordering is deliberate and
    // matters: a corrupt val_len could claim the record is 4GB long. If we
    // trusted it and read that far, we'd walk off the end of the buffer.
    // Never let an attacker-or-disk-controlled length drive a read.
    auto bad_len = bytes;
    bad_len[17] ^= 0xFF;  // low byte of val_len
    auto st_len = decode(bad_len.data(), bad_len.size(), 0, t, c);
    CHECK(st_len != DecodeStatus::Ok,
          "corrupt length field is rejected, never accepted as valid");
    CHECK(st_len == DecodeStatus::Truncated,
          "corrupt length is caught by the bounds check before the checksum");
}

} // namespace

int main() {
    std::cout << "dynamo-lite phase 0 tests\n";

    test_crc_sanity();
    test_record_roundtrip();
    test_basic_operations();
    test_recovery_after_clean_close();
    test_torn_write_at_tail();
    test_corruption_detected();
    test_compaction();
    test_range_scan();
    test_concurrent_writers();

    std::cout << "\n--------------------------------\n";
    std::cout << "passed: " << g_passed << "   failed: " << g_failed << "\n";
    return g_failed == 0 ? 0 : 1;
}
