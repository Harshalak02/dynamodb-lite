// Phase 3 interactive demo: a replicated, snapshotting cluster.
//
// The partition is a Raft group of 3 replicas. Write some data, kill the
// leader's node, watch the group elect a new leader and keep serving. Write a
// lot and watch the log compact itself via snapshots instead of growing forever.

#include "replicated_cluster.h"

#include <chrono>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>

using namespace dynamolite;
using namespace std::chrono_literals;

namespace {

void print_help() {
    std::cout <<
        "data:\n"
        "  put <key> <value>     write (routed to the owning partition's leader)\n"
        "  get <key>             strong read from the leader\n"
        "  del <key>             delete\n"
        "  fill <n>              write n keys for experimenting\n"
        "\n"
        "cluster:\n"
        "  status                partitions, replicas, leaders, log sizes\n"
        "  snapshot <pid>        force a snapshot + log compaction on a partition\n"
        "  split [pid]           split a partition (default: the largest) into\n"
        "                        two independent Raft groups, moving half the data\n"
        "  autosplit [thresh]    split every partition over `thresh` keys (default 100)\n"
        "\n"
        "break things:\n"
        "  killnode <node>       take a whole node down (all its replicas)\n"
        "  revivenode <node>     bring it back (it catches up, via snapshot if needed)\n"
        "  killreplica <pid> <node>   down just one partition's replica on one node\n"
        "  revivereplica <pid> <node>\n"
        "  heal                  clear all faults\n"
        "\n"
        "  help / exit\n";
}

void show_status(ReplicatedCluster& c) {
    auto pls = c.placements();
    std::cout << pls.size() << " partition(s), "
              << c.node_ids().size() << " node(s)\n";
    for (const auto& pl : pls) {
        std::cout << "partition " << pl.id << "  " << pl.range.to_string() << "\n";
        for (const auto& node : pl.replicas) {
            auto* r = c.replica(pl.id, node);
            if (!r) continue;
            RaftStatus s = r->status();
            bool up = c.net()->node_up(node);
            std::cout << "   " << std::left << std::setw(5) << node
                      << std::setw(11) << role_name(s.role)
                      << " term=" << std::setw(4) << s.term
                      << " logidx=" << std::setw(6) << s.last_log_index
                      << " entries_on_disk=" << std::setw(5) << s.log_entries
                      << " keys=" << std::setw(5) << r->key_count()
                      << (up ? "" : "  [NODE DOWN]") << "\n";
        }
    }
    std::cout << "(entries_on_disk << logidx means snapshots compacted the log)\n";
}

} // namespace

int main(int argc, char** argv) {
    std::string dir = "./rcluster";
    int nodes = 3, rf = 3;
    uint64_t snap_every = 50;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--dir" && i + 1 < argc)        dir = argv[++i];
        else if (a == "--nodes" && i + 1 < argc) nodes = std::atoi(argv[++i]);
        else if (a == "--rf" && i + 1 < argc)    rf = std::atoi(argv[++i]);
        else if (a == "--snapshot-every" && i + 1 < argc) snap_every = std::atoll(argv[++i]);
        else if (a == "--help") {
            std::cout << "usage: " << argv[0]
                      << " [--dir P] [--nodes N] [--rf R] [--snapshot-every K]\n";
            return 0;
        }
    }

    RaftConfig cfg;
    cfg.election_timeout_min_ms = 300;
    cfg.election_timeout_max_ms = 600;
    cfg.heartbeat_interval_ms   = 60;
    cfg.sync_on_write           = false;
    cfg.snapshot_every          = snap_every;

    auto c = ReplicatedCluster::create(dir, nodes, rf, cfg);
    if (!c) { std::cerr << "failed to create cluster\n"; return 1; }
    c->start();

    std::cout << "dynamodb-lite phase 4 — replicated cluster with splitting\n"
              << nodes << " nodes, replication factor " << rf
              << ", snapshot every " << snap_every << " entries\n";

    auto pid0 = c->placements()[0].id;
    std::string leader = c->wait_for_leader(pid0, 3000);
    std::cout << "partition " << pid0 << " leader: "
              << (leader.empty() ? "(none yet)" : leader) << "\n";
    std::cout << "type 'help' for commands\n";

    std::string line;
    while (true) {
        std::cout << "> " << std::flush;
        if (!std::getline(std::cin, line)) break;
        std::istringstream iss(line);
        std::string cmd;
        if (!(iss >> cmd)) continue;

        if (cmd == "exit" || cmd == "quit") break;
        if (cmd == "help") { print_help(); continue; }

        if (cmd == "put") {
            std::string k, v;
            if (!(iss >> k >> v)) { std::cout << "usage: put <key> <value>\n"; continue; }
            auto t0 = std::chrono::steady_clock::now();
            bool ok = c->put(k, v, 3000);
            auto ms = std::chrono::duration<double, std::milli>(
                          std::chrono::steady_clock::now() - t0).count();
            std::cout << (ok ? "committed" : "NOT COMMITTED")
                      << " in " << ms << "ms\n";

        } else if (cmd == "get") {
            std::string k;
            if (!(iss >> k)) { std::cout << "usage: get <key>\n"; continue; }
            auto v = c->get(k, ReadMode::Strong);
            std::cout << (v ? *v : "(nil or no leader)") << "\n";

        } else if (cmd == "del") {
            std::string k;
            if (!(iss >> k)) { std::cout << "usage: del <key>\n"; continue; }
            std::cout << (c->del(k) ? "committed\n" : "NOT COMMITTED\n");

        } else if (cmd == "fill") {
            int n = 100; iss >> n;
            int ok = 0;
            for (int i = 0; i < n; ++i) {
                char buf[32]; std::snprintf(buf, sizeof(buf), "key%05d", i);
                if (c->put(buf, "v" + std::to_string(i), 3000)) ok++;
            }
            std::cout << "committed " << ok << "/" << n << "\n";

        } else if (cmd == "status") {
            show_status(*c);

        } else if (cmd == "snapshot") {
            PartitionId pid = pid0; iss >> pid;
            std::string ld = c->wait_for_leader(pid, 1000);
            auto* r = ld.empty() ? nullptr : c->replica(pid, ld);
            if (r) {
                uint64_t idx = r->raft()->take_snapshot();
                std::cout << "snapshot taken on " << ld << " through index " << idx << "\n";
            } else std::cout << "no leader for that partition\n";

        } else if (cmd == "split") {
            PartitionId pid = 0; iss >> pid;
            auto t0 = std::chrono::steady_clock::now();
            SplitResult sr = pid ? c->split(pid) : c->split_largest();
            auto ms = std::chrono::duration<double, std::milli>(
                          std::chrono::steady_clock::now() - t0).count();
            if (sr.ok) {
                std::cout << "split partition " << sr.source_id << " at '"
                          << sr.midpoint << "' in " << ms << "ms\n"
                          << "  -> new partition " << sr.new_id
                          << " moved " << sr.keys_moved << " keys to [";
                for (size_t i = 0; i < sr.target_nodes.size(); ++i)
                    std::cout << (i ? "," : "") << sr.target_nodes[i];
                std::cout << "]\n";
            } else {
                std::cout << "split failed: " << sr.error << "\n";
            }

        } else if (cmd == "autosplit") {
            size_t thresh = 100; iss >> thresh;
            int n = c->auto_split(thresh);
            std::cout << n << " partition(s) auto-split (threshold " << thresh << ")\n";

        } else if (cmd == "killnode") {
            std::string n; if (!(iss >> n)) { std::cout << "usage: killnode <node>\n"; continue; }
            c->net()->disconnect_node(n);
            std::cout << n << " down. watch 'status' for re-election.\n";

        } else if (cmd == "revivenode") {
            std::string n; if (!(iss >> n)) { std::cout << "usage: revivenode <node>\n"; continue; }
            c->net()->reconnect_node(n);
            std::cout << n << " back. it will catch up, via snapshot if far behind.\n";

        } else if (cmd == "killreplica") {
            PartitionId pid; std::string n;
            if (!(iss >> pid >> n)) { std::cout << "usage: killreplica <pid> <node>\n"; continue; }
            c->net()->disconnect_replica(pid, n);
            std::cout << "replica of p" << pid << " on " << n << " down\n";

        } else if (cmd == "revivereplica") {
            PartitionId pid; std::string n;
            if (!(iss >> pid >> n)) { std::cout << "usage: revivereplica <pid> <node>\n"; continue; }
            c->net()->reconnect_replica(pid, n);
            std::cout << "replica of p" << pid << " on " << n << " back\n";

        } else if (cmd == "heal") {
            c->net()->heal();
            std::cout << "healed.\n";

        } else {
            std::cout << "unknown command: " << cmd << " (try 'help')\n";
        }
    }

    c->stop();
    std::cout << "shutting down\n";
    return 0;
}
