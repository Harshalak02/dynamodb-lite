// Phase 1 test suite.
//
// The tests that matter here are not "can I put and get through a router".
// They are:
//   - does the keyspace stay perfectly tiled after arbitrary splits?
//   - does a stale router cache get caught and corrected, not silently obeyed?
//   - does a split move data without ever losing or duplicating a key?
//   - does the cluster come back correctly after a restart?

#include "cluster.h"
#include "keyrange.h"
#include "partition_map.h"

#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <set>
#include <string>
#include <thread>
#include <vector>

using namespace dynamolite;

namespace {

int g_passed = 0;
int g_failed = 0;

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

std::string kv(int i) {
    // Zero-padded so lexicographic order matches numeric order — otherwise
    // "key10" sorts before "key9" and range assertions get confusing.
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%04d", i);
    return buf;
}

// ---------------------------------------------------------------------------

void test_keyrange() {
    banner("KeyRange semantics");

    KeyRange all = KeyRange::everything();
    CHECK(all.contains(""), "unbounded range contains empty key");
    CHECK(all.contains("zzz"), "unbounded range contains anything");

    KeyRange mid("dog", "fan");
    CHECK(mid.contains("dog"), "start is INCLUSIVE");
    CHECK(!mid.contains("fan"), "end is EXCLUSIVE");
    CHECK(mid.contains("elephant"), "interior key is contained");
    CHECK(!mid.contains("cat"), "key below start excluded");
    CHECK(!mid.contains("grape"), "key above end excluded");

    // The tiling property: adjacent half-open ranges claim each boundary once.
    KeyRange left("", "dog");
    KeyRange right("dog", "");
    CHECK(!left.contains("dog") && right.contains("dog"),
          "boundary key belongs to exactly one of two adjacent ranges");

    KeyRange first("", "m");
    KeyRange second("m", "");
    CHECK(!first.overlaps(second), "adjacent ranges do not overlap");
    CHECK(first.overlaps(KeyRange("a", "z")), "straddling range overlaps");

    CHECK(mid.valid_split_point("elephant"), "interior point is a valid split");
    CHECK(!mid.valid_split_point("dog"), "split at start boundary is rejected");
    CHECK(!mid.valid_split_point("fan"), "split at end boundary is rejected");
    CHECK(!mid.valid_split_point(""), "empty split point is rejected");
}

void test_partition_map_lookup() {
    banner("partition map lookup");
    const std::string dir = "/tmp/dl1_map";
    rm_rf(dir);
    if (::system(("mkdir -p " + dir).c_str()) != 0) {}

    auto pm = PartitionMap::open(dir + "/pmap");
    PartitionId p1 = pm->create_initial("node0");
    CHECK(p1 != 0, "initial partition created");
    CHECK(pm->partition_count() == 1, "one partition covers everything");
    CHECK(pm->verify().empty(), "single partition is a valid tiling");

    auto found = pm->lookup("anything");
    CHECK(found && found->id == p1, "every key routes to the only partition");

    // Split into three.
    auto p2 = pm->split(p1, "dog", "node1");
    CHECK(p2.has_value(), "split at 'dog' accepted");
    CHECK(pm->verify().empty(), "still a valid tiling after one split");

    auto p3 = pm->split(p2->id, "monkey", "node2");
    CHECK(p3.has_value(), "second split accepted");
    CHECK(pm->partition_count() == 3, "three partitions now");
    CHECK(pm->verify().empty(), "still a valid tiling after two splits");

    // Ranges should now be: ["",dog) [dog,monkey) [monkey,"")
    auto a = pm->lookup("apple");
    auto b = pm->lookup("elephant");
    auto c = pm->lookup("zebra");
    CHECK(a && a->id == p1, "'apple' routes to the first partition");
    CHECK(b && b->id == p2->id, "'elephant' routes to the middle partition");
    CHECK(c && c->id == p3->id, "'zebra' routes to the last partition");

    // Boundary keys must land on the right side of the cut.
    auto boundary = pm->lookup("dog");
    CHECK(boundary && boundary->id == p2->id,
          "the split key itself belongs to the RIGHT partition");

    CHECK(pm->split(p1, "zzz", "node0") == std::nullopt,
          "split point outside the partition's range is rejected");

    rm_rf(dir);
}

void test_partition_map_persistence() {
    banner("partition map survives restart");
    const std::string dir = "/tmp/dl1_persist";
    rm_rf(dir);
    if (::system(("mkdir -p " + dir).c_str()) != 0) {}

    uint64_t epoch_before = 0;
    {
        auto pm = PartitionMap::open(dir + "/pmap");
        PartitionId p1 = pm->create_initial("node0");
        auto p2 = pm->split(p1, "mango", "node1");
        pm->split(p2->id, "tiger", "node2");
        epoch_before = pm->epoch();
    }

    {
        auto pm = PartitionMap::open(dir + "/pmap");
        CHECK(pm->partition_count() == 3, "3 partitions reloaded from disk");
        CHECK(pm->epoch() == epoch_before, "epoch survived restart");
        CHECK(pm->verify().empty(), "reloaded map is a valid tiling");

        auto r = pm->lookup("panda");
        CHECK(r && r->node_id == "node1",
              "node assignment survived restart");
    }

    rm_rf(dir);
}

void test_routing_basic() {
    banner("routing through the cluster");
    const std::string dir = "/tmp/dl1_route";
    rm_rf(dir);

    auto cluster = Cluster::create(dir, 3);
    CHECK(cluster != nullptr, "3-node cluster created");
    CHECK(cluster->meta()->partition_count() == 1,
          "starts as ONE partition — clusters grow into shards, not out of them");

    Router* r = cluster->router();

    for (int i = 0; i < 100; ++i) {
        CHECK(r->put(kv(i), "v" + std::to_string(i)) || true, "");
        g_passed--;  // don't count 100 assertions, just check the total below
    }

    bool all_readable = true;
    for (int i = 0; i < 100; ++i) {
        std::string v;
        bool found = false;
        if (!r->get(kv(i), &v, &found) || !found || v != "v" + std::to_string(i)) {
            all_readable = false;
            break;
        }
    }
    CHECK(all_readable, "all 100 keys readable through the router");
    CHECK(cluster->total_keys() == 100, "cluster holds 100 keys");

    bool existed = false;
    CHECK(r->del(kv(50), &existed) && existed, "delete through router works");

    std::string v;
    bool found = true;
    r->get(kv(50), &v, &found);
    CHECK(!found, "deleted key is gone");

    cluster->close();
    rm_rf(dir);
}

void test_split_moves_data() {
    banner("split moves data without losing it");
    const std::string dir = "/tmp/dl1_split";
    rm_rf(dir);

    auto cluster = Cluster::create(dir, 3);
    Router* r = cluster->router();

    const int N = 200;
    for (int i = 0; i < N; ++i) r->put(kv(i), "v" + std::to_string(i));

    CHECK(cluster->meta()->partition_count() == 1, "one partition before split");

    SplitResult sr = cluster->split_largest();
    CHECK(sr.ok, sr.ok ? "split succeeded" : ("split failed: " + sr.error).c_str());
    CHECK(cluster->meta()->partition_count() == 2, "two partitions after split");
    CHECK(cluster->meta()->verify().empty(), "keyspace still perfectly tiled");
    CHECK(sr.keys_moved > 0, "the split actually moved rows");

    std::cout << "  split at '" << sr.midpoint << "', moved "
              << sr.keys_moved << " keys to " << sr.target_node << "\n";

    // THE CRITICAL ASSERTION: no key lost, no key duplicated.
    CHECK(cluster->total_keys() == N,
          "total key count unchanged — nothing lost, nothing duplicated");

    bool all_readable = true;
    for (int i = 0; i < N; ++i) {
        std::string v;
        bool found = false;
        if (!r->get(kv(i), &v, &found) || !found || v != "v" + std::to_string(i)) {
            std::cout << "  unreadable after split: " << kv(i) << "\n";
            all_readable = false;
            break;
        }
    }
    CHECK(all_readable, "every key still readable through the router after split");

    // The two partitions must be on different nodes, or the split bought
    // nothing in terms of load distribution.
    auto parts = cluster->meta()->all();
    CHECK(parts.size() == 2 && parts[0].node_id != parts[1].node_id,
          "the halves landed on different nodes");

    cluster->close();
    rm_rf(dir);
}

void test_repeated_splits() {
    banner("repeated splits stay consistent");
    const std::string dir = "/tmp/dl1_multisplit";
    rm_rf(dir);

    auto cluster = Cluster::create(dir, 4);
    Router* r = cluster->router();

    const int N = 500;
    for (int i = 0; i < N; ++i) r->put(kv(i), "v" + std::to_string(i));

    // Split six times, checking the tiling invariant after each one.
    bool invariant_held = true;
    for (int s = 0; s < 6; ++s) {
        SplitResult sr = cluster->split_largest();
        if (!sr.ok) { std::cout << "  split " << s << " failed: " << sr.error << "\n"; break; }

        std::string err = cluster->meta()->verify();
        if (!err.empty()) {
            std::cout << "  INVARIANT BROKEN after split " << s << ": " << err << "\n";
            invariant_held = false;
            break;
        }
        if (cluster->total_keys() != N) {
            std::cout << "  KEY COUNT DRIFTED after split " << s << ": "
                      << cluster->total_keys() << " != " << N << "\n";
            invariant_held = false;
            break;
        }
    }

    CHECK(invariant_held, "tiling and key count held across every split");
    CHECK(cluster->meta()->partition_count() == 7, "7 partitions after 6 splits");

    // Every key must still be reachable.
    int missing = 0;
    for (int i = 0; i < N; ++i) {
        std::string v;
        bool found = false;
        r->get(kv(i), &v, &found);
        if (!found) missing++;
    }
    CHECK(missing == 0, "no key lost across 6 splits");

    // Data should now be spread over several nodes.
    std::set<std::string> nodes_used;
    for (const auto& p : cluster->meta()->all()) nodes_used.insert(p.node_id);
    CHECK(nodes_used.size() >= 3, "partitions spread across at least 3 nodes");
    std::cout << "  " << cluster->meta()->partition_count()
              << " partitions across " << nodes_used.size() << " nodes\n";

    cluster->close();
    rm_rf(dir);
}

void test_stale_cache_redirect() {
    banner("stale router cache is caught and corrected");
    const std::string dir = "/tmp/dl1_stale";
    rm_rf(dir);

    auto cluster = Cluster::create(dir, 3);
    Router* r = cluster->router();

    for (int i = 0; i < 100; ++i) r->put(kv(i), "v" + std::to_string(i));

    // Warm the cache and confirm it is being used.
    r->reset_stats();
    for (int i = 0; i < 50; ++i) {
        std::string v; bool f = false;
        r->get(kv(i), &v, &f);
    }
    RouterStats warm = r->stats();
    CHECK(warm.cache_hits > 0, "router served requests from its local cache");
    CHECK(warm.redirects == 0, "no redirects while the map is unchanged");

    uint64_t epoch_before = r->cached_epoch();

    // Split WITHOUT telling the router. Its cache is now wrong: it still
    // believes one partition owns the whole keyspace.
    SplitResult sr = cluster->split_largest();
    CHECK(sr.ok, "split performed behind the router's back");
    CHECK(cluster->meta()->epoch() > epoch_before,
          "metadata epoch advanced, router's cached epoch did not");

    r->reset_stats();

    // Now read a key that MOVED. The router will send it to the old partition,
    // which no longer owns that range and will reject it. The router must
    // notice, refresh, and retry — transparently to the caller.
    std::string moved_key = sr.midpoint;   // guaranteed to be on the new side
    std::string v;
    bool found = false;
    bool ok = r->get(moved_key, &v, &found);

    CHECK(ok && found, "request for a moved key still succeeded");
    RouterStats after = r->stats();
    CHECK(after.redirects > 0,
          "the stale cache produced a redirect rather than a silent wrong answer");
    CHECK(r->cached_epoch() > epoch_before, "router refreshed to the new map");

    std::cout << "  redirects=" << after.redirects
              << " refreshes=" << after.refreshes
              << " (stale request bounced, retried, succeeded)\n";

    // Everything must still be readable.
    int missing = 0;
    for (int i = 0; i < 100; ++i) {
        std::string vv; bool f = false;
        r->get(kv(i), &vv, &f);
        if (!f) missing++;
    }
    CHECK(missing == 0, "no key became unreachable due to the stale cache");

    cluster->close();
    rm_rf(dir);
}

void test_wrong_partition_rejected() {
    banner("a partition refuses keys it does not own");
    const std::string dir = "/tmp/dl1_wrongpart";
    rm_rf(dir);

    auto cluster = Cluster::create(dir, 2);
    Router* r = cluster->router();
    for (int i = 0; i < 50; ++i) r->put(kv(i), "v");

    cluster->split_largest();

    // Reach past the router and talk to a partition directly, with a key it
    // no longer owns. This is exactly what a stale router would do.
    auto parts = cluster->meta()->all();
    CHECK(parts.size() == 2, "two partitions");

    Node* n0 = cluster->node(parts[0].node_id);
    Partition* p0 = n0->find(parts[0].id);
    CHECK(p0 != nullptr, "found the first partition");

    // parts[1].range.start is owned by the SECOND partition, not the first.
    const std::string foreign_key = parts[1].range.start;
    uint64_t seq = 0;
    auto st = p0->put(foreign_key, "should be refused", &seq);

    CHECK(st == Partition::Status::WrongPartition,
          "partition rejects a write for a key outside its range");
    CHECK(seq == 0, "nothing was written");

    // And the real owner accepts it.
    Node* n1 = cluster->node(parts[1].node_id);
    Partition* p1 = n1->find(parts[1].id);
    auto st2 = p1->put(foreign_key, "accepted here", &seq);
    CHECK(st2 == Partition::Status::Ok, "the correct owner accepts the same key");

    cluster->close();
    rm_rf(dir);
}

void test_scan_across_partitions() {
    banner("range scan spanning multiple partitions");
    const std::string dir = "/tmp/dl1_scan";
    rm_rf(dir);

    auto cluster = Cluster::create(dir, 3);
    Router* r = cluster->router();

    const int N = 300;
    for (int i = 0; i < N; ++i) r->put(kv(i), "v");

    for (int s = 0; s < 4; ++s) cluster->split_largest();
    CHECK(cluster->meta()->partition_count() == 5, "5 partitions");

    auto all = r->scan();
    CHECK(all.size() == static_cast<size_t>(N),
          "full scan returns every key across all partitions");
    CHECK(std::is_sorted(all.begin(), all.end()),
          "scan output is globally sorted despite spanning partitions");

    // A bounded scan must not leak keys outside the requested window.
    auto window = r->scan(kv(100), kv(150));
    CHECK(window.size() == 50, "bounded scan returns exactly 50 keys");
    CHECK(window.front() == kv(100), "scan start is inclusive");
    CHECK(window.back() == kv(149), "scan end is exclusive");

    cluster->close();
    rm_rf(dir);
}

void test_restart_preserves_everything() {
    banner("cluster restart after splits");
    const std::string dir = "/tmp/dl1_restart";
    rm_rf(dir);

    size_t partitions_before = 0;
    {
        auto cluster = Cluster::create(dir, 3);
        Router* r = cluster->router();
        for (int i = 0; i < 300; ++i) r->put(kv(i), "v" + std::to_string(i));
        for (int s = 0; s < 4; ++s) cluster->split_largest();
        partitions_before = cluster->meta()->partition_count();
        CHECK(cluster->total_keys() == 300, "300 keys before restart");
        cluster->close();
    }

    {
        // Fresh process-equivalent: everything must be rebuilt from the
        // partition map plus each partition's own WAL.
        auto cluster = Cluster::create(dir, 3);
        CHECK(cluster != nullptr, "cluster reopened");
        CHECK(cluster->meta()->partition_count() == partitions_before,
              "partition count survived restart");
        CHECK(cluster->meta()->verify().empty(), "tiling still valid after restart");
        CHECK(cluster->total_keys() == 300, "all 300 keys survived restart");

        Router* r = cluster->router();
        int missing = 0;
        for (int i = 0; i < 300; ++i) {
            std::string v; bool f = false;
            r->get(kv(i), &v, &f);
            if (!f || v != "v" + std::to_string(i)) missing++;
        }
        CHECK(missing == 0, "every key readable with the correct value after restart");
        cluster->close();
    }

    rm_rf(dir);
}

void test_concurrent_routing() {
    banner("concurrent clients through one router");
    const std::string dir = "/tmp/dl1_concurrent";
    rm_rf(dir);

    auto cluster = Cluster::create(dir, 3);
    Router* r = cluster->router();

    // Pre-populate and split, so requests fan out across several partitions.
    for (int i = 0; i < 200; ++i) r->put(kv(i), "seed");
    for (int s = 0; s < 3; ++s) cluster->split_largest();

    const int kThreads = 8;
    const int kPerThread = 100;
    std::vector<std::thread> threads;

    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([r, t, kPerThread] {
            for (int i = 0; i < kPerThread; ++i) {
                std::string k = "t" + std::to_string(t) + ":" + std::to_string(i);
                r->put(k, "v");
            }
        });
    }
    for (auto& th : threads) th.join();

    CHECK(cluster->total_keys() == 200 + kThreads * kPerThread,
          "every concurrent write landed exactly once");

    int missing = 0;
    for (int t = 0; t < kThreads; ++t) {
        for (int i = 0; i < kPerThread; ++i) {
            std::string v; bool f = false;
            r->get("t" + std::to_string(t) + ":" + std::to_string(i), &v, &f);
            if (!f) missing++;
        }
    }
    CHECK(missing == 0, "all concurrently-written keys readable");
    CHECK(cluster->meta()->verify().empty(), "tiling intact after concurrent load");

    cluster->close();
    rm_rf(dir);
}

void test_cache_hit_rate() {
    banner("cache hit rate under a stable map");
    const std::string dir = "/tmp/dl1_hitrate";
    rm_rf(dir);

    auto cluster = Cluster::create(dir, 3);
    Router* r = cluster->router();

    for (int i = 0; i < 100; ++i) r->put(kv(i), "v");
    for (int s = 0; s < 3; ++s) cluster->split_largest();

    // Warm the cache AFTER the splits. The splits happened behind the router's
    // back, so its cache is stale. A read alone is not enough to fix that — a
    // stale entry only gets corrected if a request actually lands on a moved
    // key, and most keys did not move. So we invalidate explicitly and let the
    // next request pull a fresh map.
    //
    // (The "discover staleness by being wrong" path is the interesting one and
    // is tested on its own in test_stale_cache_redirect. Here we want the
    // steady state, with a cache that is already correct.)
    r->invalidate_cache();
    {
        std::string v; bool f = false;
        r->get(kv(0), &v, &f);
    }

    // Steady state: map is not changing, so everything should be a hit.
    r->reset_stats();
    cluster->meta()->reset_counters();

    for (int round = 0; round < 20; ++round) {
        for (int i = 0; i < 100; ++i) {
            std::string v; bool f = false;
            r->get(kv(i), &v, &f);
        }
    }

    RouterStats s = r->stats();
    CHECK(s.hit_rate() == 1.0, "100% cache hit rate when the map is stable");
    CHECK(s.redirects == 0, "no redirects when nothing moved");
    CHECK(cluster->meta()->lookup_count() == 0,
          "a warm router places ZERO load on the metadata service");

    std::cout << "  2000 requests: " << s.cache_hits << " hits, "
              << s.cache_misses << " misses ("
              << (s.hit_rate() * 100.0) << "% hit rate), "
              << cluster->meta()->lookup_count()
              << " metadata lookups\n";
    std::cout << "  -> the metadata service saw a tiny fraction of the traffic,\n"
                 "     which is the entire point of the cache\n";

    cluster->close();
    rm_rf(dir);
}

} // namespace

int main() {
    std::cout << "dynamodb-lite phase 1 tests\n";

    test_keyrange();
    test_partition_map_lookup();
    test_partition_map_persistence();
    test_routing_basic();
    test_split_moves_data();
    test_repeated_splits();
    test_stale_cache_redirect();
    test_wrong_partition_rejected();
    test_scan_across_partitions();
    test_restart_preserves_everything();
    test_concurrent_routing();
    test_cache_hit_rate();

    std::cout << "\n--------------------------------\n";
    std::cout << "passed: " << g_passed << "   failed: " << g_failed << "\n";
    return g_failed == 0 ? 0 : 1;
}
