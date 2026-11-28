// Phase 2 test suite.
//
// These tests are the point of the whole phase. Anyone can write code that
// replicates data when nothing goes wrong. What earns the word "consensus" is
// behaving correctly when the network splits, the leader dies mid-write, and
// a deposed leader comes back believing it is still in charge.
//
// Every test here breaks something on purpose and then asserts the cluster
// still cannot lie about what it committed.

#include "network.h"
#include "raft.h"
#include "replicated_store.h"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

using namespace dynamolite;
using namespace std::chrono_literals;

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
    if (std::system(cmd.c_str()) != 0) {}
}

void banner(const char* name) {
    std::cout << "\n=== " << name << " ===\n";
}

// A test cluster: N replicas on a fault-injectable network.
struct TestCluster {
    std::string dir;
    Network net;
    std::vector<std::string> ids;
    std::vector<std::unique_ptr<ReplicatedStore>> nodes;

    TestCluster(const std::string& d, int n, RaftConfig cfg = {}) : dir(d) {
        rm_rf(dir);
        if (::system(("mkdir -p " + dir).c_str()) != 0) {}

        // Fast enough for quick tests, with the ratio the paper recommends:
        // the heartbeat interval an order of magnitude below the minimum
        // election timeout. Too narrow a gap and ordinary scheduling jitter or
        // lock contention makes a healthy follower time out and call a
        // pointless election, which then costs the cluster a leader.
        cfg.election_timeout_min_ms = 400;
        cfg.election_timeout_max_ms = 700;
        cfg.heartbeat_interval_ms   = 40;
        cfg.sync_on_write           = false;   // speed; durability tested separately

        for (int i = 0; i < n; ++i) ids.push_back("n" + std::to_string(i));

        for (const auto& id : ids) {
            auto rs = ReplicatedStore::create(id, ids, dir + "/" + id,
                                              net.transport_for(id), cfg);
            net.add(id, rs->raft());
            nodes.push_back(std::move(rs));
        }
    }

    ~TestCluster() {
        for (auto& n : nodes) if (n) n->stop();
        nodes.clear();
        rm_rf(dir);
    }

    void start() { for (auto& n : nodes) n->start(); }

    ReplicatedStore* by_id(const std::string& id) {
        for (size_t i = 0; i < ids.size(); ++i)
            if (ids[i] == id) return nodes[i].get();
        return nullptr;
    }

    // Wait until exactly one leader exists. Returns it, or nullptr on timeout.
    ReplicatedStore* wait_for_leader(int timeout_ms = 3000) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            auto leaders = find_leaders();
            if (leaders.size() == 1) return leaders[0];
            std::this_thread::sleep_for(10ms);
        }
        return nullptr;
    }

    std::vector<ReplicatedStore*> find_leaders() {
        std::vector<ReplicatedStore*> out;
        for (auto& n : nodes) if (n && n->is_leader()) out.push_back(n.get());
        return out;
    }

    // Leaders that can actually still reach a majority. A partitioned-away
    // leader may briefly still call itself one until it learns otherwise; that
    // is allowed by Raft, because it cannot COMMIT anything.
    std::vector<ReplicatedStore*> find_leaders_in(const std::vector<std::string>& group) {
        std::vector<ReplicatedStore*> out;
        for (const auto& id : group) {
            auto* n = by_id(id);
            if (n && n->is_leader()) out.push_back(n);
        }
        return out;
    }

    ReplicatedStore* wait_for_leader_in(const std::vector<std::string>& group,
                                        int timeout_ms = 3000) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            auto ls = find_leaders_in(group);
            if (ls.size() == 1) return ls[0];
            std::this_thread::sleep_for(10ms);
        }
        return nullptr;
    }

    bool wait_for_commit_everywhere(uint64_t index, int timeout_ms = 3000) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            bool all = true;
            for (auto& n : nodes) {
                if (!n) continue;
                if (n->raft()->last_applied() < index) { all = false; break; }
            }
            if (all) return true;
            std::this_thread::sleep_for(10ms);
        }
        return false;
    }

    // Wait until every replica has APPLIED everything the leader has COMMITTED.
    //
    // Prefer this over waiting for a hardcoded index. Raft inserts a no-op
    // entry whenever a leader is elected, so log indices do not line up with
    // the number of client writes — and they shift again after every election.
    // Asserting on "index >= 20" is brittle; asserting on "everyone caught up
    // with the leader" is what we actually mean.
    bool wait_for_convergence(int timeout_ms = 4000) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            auto leaders = find_leaders();
            if (leaders.size() == 1) {
                const uint64_t target = leaders[0]->raft()->commit_index();
                if (target > 0) {
                    bool all = true;
                    for (auto& n : nodes) {
                        if (!n) continue;
                        if (n->raft()->last_applied() < target) { all = false; break; }
                    }
                    if (all) return true;
                }
            }
            std::this_thread::sleep_for(10ms);
        }
        return false;
    }

    // Wait for one node to finish applying its committed backlog. A freshly
    // elected leader has every committed entry in its log instantly, but
    // running them through the state machine takes a moment.
    static bool wait_applied(ReplicatedStore* n, int timeout_ms = 3000) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            auto st = n->status();
            if (st.commit_index > 0 && st.last_applied >= st.commit_index) return true;
            std::this_thread::sleep_for(10ms);
        }
        return false;
    }
};

// ---------------------------------------------------------------------------

void test_election_basic() {
    banner("a leader is elected from a healthy cluster");
    TestCluster c("/tmp/dl2_elect", 3);
    c.start();

    auto* leader = c.wait_for_leader();
    CHECK(leader != nullptr, "exactly one leader emerged");
    if (!leader) return;

    CHECK(c.find_leaders().size() == 1, "ELECTION SAFETY: never more than one leader");
    CHECK(leader->status().term >= 1, "term advanced past 0");

    // Everyone must agree on who leads.
    int agree = 0;
    for (auto& n : c.nodes) if (n->leader_id() == leader->status().id) agree++;
    CHECK(agree == 3, "all three nodes agree on the leader's identity");

    std::cout << "  leader=" << leader->status().id
              << " term=" << leader->status().term << "\n";
}

void test_no_leader_without_majority() {
    banner("no majority, no leader");
    TestCluster c("/tmp/dl2_nomajority", 3);

    // Isolate two of three BEFORE starting. The remaining node can reach nobody
    // and can never collect 2 votes.
    c.net.disconnect("n1");
    c.net.disconnect("n2");
    c.start();

    std::this_thread::sleep_for(1200ms);

    auto leaders = c.find_leaders();
    CHECK(leaders.empty(), "a single isolated node cannot elect itself");
    std::cout << "  n0 term climbed to " << c.nodes[0]->status().term
              << " while campaigning and never winning — correct, not a bug\n";

    // Heal and a leader must appear.
    c.net.heal();
    auto* leader = c.wait_for_leader(4000);
    CHECK(leader != nullptr, "a leader appears once a majority can communicate");
}

void test_replication() {
    banner("committed writes reach every replica");
    TestCluster c("/tmp/dl2_repl", 3);
    c.start();

    auto* leader = c.wait_for_leader();
    CHECK(leader != nullptr, "leader elected");
    if (!leader) return;

    int committed = 0;
    for (int i = 0; i < 20; ++i) {
        if (leader->put("key" + std::to_string(i), "val" + std::to_string(i), 3000)) {
            committed++;
        }
    }
    CHECK(committed == 20, "all 20 writes committed");
    CHECK(leader->key_count() == 20, "leader applied all 20 writes");

    CHECK(c.wait_for_convergence(), "all replicas caught up with the leader");

    // Every replica must hold identical data. This is State Machine Safety.
    bool all_match = true;
    for (auto& n : c.nodes) {
        if (n->key_count() != 20) { all_match = false; break; }
        for (int i = 0; i < 20; ++i) {
            auto v = n->get("key" + std::to_string(i), ReadMode::Eventual);
            if (!v || *v != "val" + std::to_string(i)) { all_match = false; break; }
        }
    }
    CHECK(all_match, "STATE MACHINE SAFETY: every replica holds identical state");

    // Followers must refuse strong reads — they cannot prove they are current.
    for (auto& n : c.nodes) {
        if (n->is_leader()) continue;
        CHECK(!n->get("key0", ReadMode::Strong).has_value(),
              "a follower refuses a strongly-consistent read");
        CHECK(n->get("key0", ReadMode::Eventual).has_value(),
              "the same follower happily serves an eventual read");
        break;
    }
}

void test_follower_failure() {
    banner("cluster survives a follower dying");
    TestCluster c("/tmp/dl2_follower_fail", 3);
    c.start();

    auto* leader = c.wait_for_leader();
    CHECK(leader != nullptr, "leader elected");
    if (!leader) return;

    leader->put("before", "x");

    // Kill one follower. 2 of 3 remain — still a majority.
    std::string victim;
    for (const auto& id : c.ids) if (id != leader->status().id) { victim = id; break; }
    c.net.disconnect(victim);

    bool ok = leader->put("during", "y", 2000);
    CHECK(ok, "writes still commit with one of three replicas unreachable");
    CHECK(leader->is_leader(), "the leader keeps its job — it still has a majority");

    // Bring it back; it must catch up on its own.
    c.net.reconnect(victim);
    std::this_thread::sleep_for(600ms);

    auto* revived = c.by_id(victim);
    auto v = revived->get("during", ReadMode::Eventual);
    CHECK(v && *v == "y", "the returning replica caught up without intervention");
}

void test_leader_failure_reelection() {
    banner("leader dies, a new one takes over");
    TestCluster c("/tmp/dl2_leader_fail", 3);
    c.start();

    auto* old_leader = c.wait_for_leader();
    CHECK(old_leader != nullptr, "initial leader elected");
    if (!old_leader) return;

    const std::string old_id = old_leader->status().id;
    const uint64_t old_term = old_leader->status().term;

    for (int i = 0; i < 10; ++i) old_leader->put("k" + std::to_string(i), "v");
    CHECK(c.wait_for_convergence(), "10 entries committed and applied cluster-wide");

    // Kill the leader.
    c.net.disconnect(old_id);
    std::cout << "  killed leader " << old_id << " (term " << old_term << ")\n";

    // The survivors must elect someone new.
    std::vector<std::string> survivors;
    for (const auto& id : c.ids) if (id != old_id) survivors.push_back(id);

    auto* new_leader = c.wait_for_leader_in(survivors, 4000);
    CHECK(new_leader != nullptr, "survivors elected a new leader");
    if (!new_leader) return;

    CHECK(new_leader->status().id != old_id, "the new leader is a different node");
    CHECK(new_leader->status().term > old_term, "the new term is strictly higher");
    std::cout << "  new leader " << new_leader->status().id
              << " (term " << new_leader->status().term << ")\n";

    // LEADER COMPLETENESS: the new leader must hold every committed entry.
    // Give it a moment to apply its backlog first — it has the entries in its
    // log immediately, but the state machine lags by a few milliseconds.
    TestCluster::wait_applied(new_leader);
    bool has_all = true;
    for (int i = 0; i < 10; ++i) {
        auto v = new_leader->get("k" + std::to_string(i), ReadMode::Eventual);
        if (!v) { has_all = false; break; }
    }
    CHECK(has_all, "LEADER COMPLETENESS: new leader holds every committed entry");

    CHECK(new_leader->put("after_failover", "z", 2000),
          "the new leader accepts writes");
}

void test_split_brain_prevented() {
    banner("network partition cannot produce two committing leaders");
    TestCluster c("/tmp/dl2_splitbrain", 5);
    c.start();

    auto* leader = c.wait_for_leader();
    CHECK(leader != nullptr, "leader elected in a 5-node cluster");
    if (!leader) return;

    leader->put("before_partition", "x");
    c.wait_for_convergence();

    // Split 2 vs 3, deliberately putting the current leader in the MINORITY.
    const std::string leader_id = leader->status().id;
    std::vector<std::string> minority{leader_id};
    std::vector<std::string> majority;
    for (const auto& id : c.ids) {
        if (id == leader_id) continue;
        if (minority.size() < 2) minority.push_back(id);
        else majority.push_back(id);
    }

    c.net.partition(minority, majority);
    std::cout << "  partitioned " << minority.size() << " (with the old leader) vs "
              << majority.size() << "\n";

    // The old leader cannot reach 3 of 5 and therefore cannot commit.
    bool minority_write = leader->put("from_minority", "should_fail", 1200);
    CHECK(!minority_write,
          "the minority-side leader CANNOT commit — no quorum, no progress");

    // The majority side elects its own leader and makes progress.
    auto* new_leader = c.wait_for_leader_in(majority, 4000);
    CHECK(new_leader != nullptr, "the majority side elected its own leader");
    if (new_leader) {
        CHECK(new_leader->put("from_majority", "ok", 2000),
              "the majority side commits normally");
        std::cout << "  majority leader " << new_leader->status().id
                  << " term " << new_leader->status().term << " is making progress\n";
    }

    // Both sides may CLAIM leadership briefly. Only one can COMMIT. That
    // distinction is the whole of split-brain safety: liveness is sacrificed on
    // the minority side, never correctness.
    CHECK(!leader->get("from_majority", ReadMode::Eventual).has_value(),
          "the isolated leader never saw the majority's write");
}

void test_split_brain_resolves() {
    banner("healing a partition reconciles the divergent log");
    TestCluster c("/tmp/dl2_heal", 5);
    c.start();

    auto* leader = c.wait_for_leader();
    CHECK(leader != nullptr, "leader elected");
    if (!leader) return;

    leader->put("committed_before", "yes");
    c.wait_for_convergence();

    const std::string old_id = leader->status().id;
    std::vector<std::string> minority{old_id};
    std::vector<std::string> majority;
    for (const auto& id : c.ids) {
        if (id == old_id) continue;
        if (minority.size() < 2) minority.push_back(id);
        else majority.push_back(id);
    }
    c.net.partition(minority, majority);

    // The isolated leader accepts a proposal locally. It appends to its own log
    // but can never commit it. No client was ever told this succeeded.
    leader->put("doomed_write", "never_committed", 800);
    const uint64_t doomed_index = leader->raft()->last_log_index();

    auto* new_leader = c.wait_for_leader_in(majority, 4000);
    CHECK(new_leader != nullptr, "majority elected a new leader");
    if (!new_leader) return;

    for (int i = 0; i < 5; ++i) {
        new_leader->put("majority" + std::to_string(i), "v", 2000);
    }

    // Heal. The old leader must discover the higher term, step down, and have
    // its uncommitted tail overwritten.
    c.net.heal();
    std::cout << "  partition healed; old leader had an uncommitted entry at index "
              << doomed_index << "\n";
    std::this_thread::sleep_for(1500ms);

    CHECK(!leader->is_leader() || leader->status().id == new_leader->status().id,
          "the old leader stepped down after seeing a higher term");

    auto* old_node = c.by_id(old_id);
    c.wait_for_convergence(3000);
    CHECK(!old_node->get("doomed_write", ReadMode::Eventual).has_value(),
          "the uncommitted write was discarded — never acknowledged, never kept");

    bool caught_up = true;
    for (int i = 0; i < 5; ++i) {
        auto v = old_node->get("majority" + std::to_string(i), ReadMode::Eventual);
        if (!v) { caught_up = false; break; }
    }
    CHECK(caught_up, "the rejoined node adopted the majority's log");

    auto v = old_node->get("committed_before", ReadMode::Eventual);
    CHECK(v && *v == "yes",
          "an entry committed BEFORE the partition survived all of this");
}

void test_no_lost_acknowledged_writes() {
    banner("no acknowledged write is ever lost, across repeated leader kills");
    TestCluster c("/tmp/dl2_nolost", 5);
    c.start();

    std::set<std::string> acknowledged;
    int attempts = 0, accepted = 0;

    // Repeatedly: write a few keys, kill the leader, let a new one rise.
    // Every write that RETURNED TRUE must be readable at the end, no matter how
    // many leaders came and went in between.
    for (int round = 0; round < 4; ++round) {
        auto* leader = c.wait_for_leader(4000);
        if (!leader) break;

        for (int i = 0; i < 5; ++i) {
            std::string k = "r" + std::to_string(round) + "k" + std::to_string(i);
            attempts++;
            if (leader->put(k, "v", 2000)) {
                acknowledged.insert(k);
                accepted++;
            }
        }

        // Kill the leader and bring back whoever was killed previously, so the
        // cluster keeps a majority alive throughout.
        const std::string victim = leader->status().id;
        c.net.disconnect(victim);
        std::this_thread::sleep_for(700ms);
        c.net.reconnect(victim);
        std::this_thread::sleep_for(300ms);
    }

    std::this_thread::sleep_for(1200ms);
    auto* final_leader = c.wait_for_leader(4000);
    CHECK(final_leader != nullptr, "a leader exists at the end of the churn");
    if (!final_leader) return;

    // Let the leader drain its apply backlog. A freshly elected leader holds
    // every committed entry in its LOG immediately, but applying them to the
    // state machine takes a moment. Auditing before that finishes would report
    // false losses.
    TestCluster::wait_applied(final_leader, 4000);

    size_t lost = 0;
    for (const auto& k : acknowledged) {
        auto v = final_leader->get(k, ReadMode::Eventual);
        if (!v) {
            if (lost < 3) std::cout << "  LOST: " << k << "\n";
            lost++;
        }
    }

    std::cout << "  " << attempts << " attempted, " << accepted
              << " acknowledged, " << lost << " lost\n";
    CHECK(lost == 0,
          "DURABILITY: every acknowledged write survived repeated leader failures");
    CHECK(accepted > 0, "the cluster made real progress during the churn");
}

void test_log_matching_after_churn() {
    banner("all replicas converge to identical logs");
    TestCluster c("/tmp/dl2_converge", 5);
    c.start();

    auto* leader = c.wait_for_leader();
    CHECK(leader != nullptr, "leader elected");
    if (!leader) return;

    for (int i = 0; i < 15; ++i) leader->put("k" + std::to_string(i), "v", 2000);

    // Disrupt: drop a third of all messages for a while.
    c.net.set_drop_rate(0.3);
    auto* l2 = c.wait_for_leader(5000);
    if (l2) for (int i = 15; i < 25; ++i) l2->put("k" + std::to_string(i), "v", 3000);
    c.net.heal();

    std::this_thread::sleep_for(2000ms);

    // Every node must end at the same commit index with the same data.
    auto* final_leader = c.wait_for_leader(5000);
    CHECK(final_leader != nullptr, "leader stable after the disruption");
    if (!final_leader) return;

    CHECK(c.wait_for_convergence(6000),
          "every replica reached the leader's commit index");

    std::set<size_t> counts;
    for (auto& n : c.nodes) counts.insert(n->key_count());
    CHECK(counts.size() == 1,
          "LOG MATCHING: all five replicas hold exactly the same number of keys");
    std::cout << "  all replicas converged on " << *counts.begin() << " keys\n";
}

void test_persistence_across_restart() {
    banner("term, vote, and log survive a restart");
    const std::string dir = "/tmp/dl2_persist";
    rm_rf(dir);
    if (::system(("mkdir -p " + dir).c_str()) != 0) {}

    uint64_t term_before = 0;
    uint64_t last_index_before = 0;

    {
        auto log = RaftLog::open(dir + "/n0", true);
        CHECK(log != nullptr, "raft log created");

        log->set_term_and_vote(7, "n2");
        log->append(RaftOp::Put, "alpha", "1", 7);
        log->append(RaftOp::Put, "beta",  "2", 7);
        log->append(RaftOp::Delete, "alpha", "", 7);

        term_before       = log->current_term();
        last_index_before = log->last_index();
        CHECK(last_index_before == 3, "three entries appended");
    }

    {
        auto log = RaftLog::open(dir + "/n0", true);
        CHECK(log->current_term() == term_before, "currentTerm survived restart");
        CHECK(log->voted_for() == "n2",
              "votedFor survived restart — this is what prevents double voting");
        CHECK(log->last_index() == last_index_before, "log length survived restart");

        auto e = log->entry_at(2);
        CHECK(e && e->key == "beta" && e->value == "2",
              "entry contents survived restart");
        auto e3 = log->entry_at(3);
        CHECK(e3 && e3->op == RaftOp::Delete, "operation type survived restart");
    }

    rm_rf(dir);
}

void test_log_conflict_resolution() {
    banner("a follower's divergent tail is overwritten");
    const std::string dir = "/tmp/dl2_conflict";
    rm_rf(dir);
    if (::system(("mkdir -p " + dir).c_str()) != 0) {}

    auto log = RaftLog::open(dir + "/n0", false);

    // The follower has three entries from an old term.
    log->append(RaftOp::Put, "a", "old", 1);
    log->append(RaftOp::Put, "b", "old", 1);
    log->append(RaftOp::Put, "c", "old", 1);
    CHECK(log->last_index() == 3, "follower has 3 entries from term 1");

    // A new leader in term 2 says: index 1 is fine, but 2 and 3 are wrong.
    std::vector<LogEntry> incoming;
    LogEntry e2; e2.term = 2; e2.op = RaftOp::Put; e2.key = "b"; e2.value = "new";
    LogEntry e3; e3.term = 2; e3.op = RaftOp::Put; e3.key = "z"; e3.value = "new";
    incoming.push_back(e2);
    incoming.push_back(e3);

    CHECK(log->append_from_leader(1, incoming), "leader's entries accepted");
    CHECK(log->last_index() == 3, "log is still 3 long");
    CHECK(log->term_at(1) == 1, "the agreed prefix was left alone");
    CHECK(log->term_at(2) == 2, "the conflicting entry was replaced");

    auto e = log->entry_at(3);
    CHECK(e && e->key == "z",
          "the divergent tail was overwritten by the leader's version");

    // And it must survive a restart in its corrected form.
    log.reset();
    auto reopened = RaftLog::open(dir + "/n0", false);
    CHECK(reopened->last_index() == 3, "corrected log persisted");
    auto e_after = reopened->entry_at(3);
    CHECK(e_after && e_after->key == "z", "correction survived restart");

    rm_rf(dir);
}

void test_single_node_cluster() {
    banner("single-node cluster commits immediately");
    TestCluster c("/tmp/dl2_single", 1);
    c.start();

    auto* leader = c.wait_for_leader(2000);
    CHECK(leader != nullptr, "the lone node elects itself (1 vote is a majority of 1)");
    if (!leader) return;

    CHECK(leader->put("solo", "value", 1000), "write commits with no peers to ask");
    auto v = leader->get("solo", ReadMode::Strong);
    CHECK(v && *v == "value", "strong read works on the lone leader");
}

void test_concurrent_writes() {
    banner("concurrent clients against one leader");
    TestCluster c("/tmp/dl2_concurrent", 3);
    c.start();

    auto* leader = c.wait_for_leader();
    CHECK(leader != nullptr, "leader elected");
    if (!leader) return;

    const int kThreads = 4;
    const int kPerThread = 25;
    std::atomic<int> succeeded{0};
    std::vector<std::thread> threads;

    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([leader, t, kPerThread, &succeeded] {
            for (int i = 0; i < kPerThread; ++i) {
                std::string k = "t" + std::to_string(t) + "_" + std::to_string(i);
                if (leader->put(k, "v", 3000)) succeeded++;
            }
        });
    }
    for (auto& th : threads) th.join();

    CHECK(succeeded == kThreads * kPerThread, "all concurrent writes committed");
    CHECK(leader->key_count() == static_cast<size_t>(kThreads * kPerThread),
          "leader holds every key exactly once");

    CHECK(c.wait_for_convergence(5000), "all replicas caught up");

    bool all_same = true;
    for (auto& n : c.nodes) {
        if (n->key_count() != static_cast<size_t>(kThreads * kPerThread)) {
            all_same = false;
            break;
        }
    }
    CHECK(all_same, "every replica holds the identical key set after concurrency");
}

} // namespace

int main() {
    std::cout << "dynamodb-lite phase 2 tests (raft consensus)\n";

    test_persistence_across_restart();
    test_log_conflict_resolution();
    test_single_node_cluster();
    test_election_basic();
    test_no_leader_without_majority();
    test_replication();
    test_follower_failure();
    test_leader_failure_reelection();
    test_split_brain_prevented();
    test_split_brain_resolves();
    test_log_matching_after_churn();
    test_no_lost_acknowledged_writes();
    test_concurrent_writes();

    std::cout << "\n--------------------------------\n";
    std::cout << "passed: " << g_passed << "   failed: " << g_failed << "\n";
    return g_failed == 0 ? 0 : 1;
}
