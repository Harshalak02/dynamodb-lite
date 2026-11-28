// An interactive 5-node Raft cluster you can break with your hands.
//
// The whole point is the `kill` and `partition` commands: type them and watch
// the cluster elect a new leader, refuse to commit on the minority side, and
// then reconcile when you heal it.

#include "network.h"
#include "raft.h"
#include "replicated_store.h"

#include <chrono>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace dynamolite;
using namespace std::chrono_literals;

namespace {

struct Demo {
    std::string dir;
    Network net;
    std::vector<std::string> ids;
    std::vector<std::unique_ptr<ReplicatedStore>> nodes;

    Demo(const std::string& d, int n, bool sync) : dir(d) {
        if (::system(("mkdir -p " + dir).c_str()) != 0) {}

        RaftConfig cfg;
        cfg.election_timeout_min_ms = 300;
        cfg.election_timeout_max_ms = 600;
        cfg.heartbeat_interval_ms   = 60;
        cfg.sync_on_write           = sync;

        for (int i = 0; i < n; ++i) ids.push_back("n" + std::to_string(i));
        for (const auto& id : ids) {
            auto rs = ReplicatedStore::create(id, ids, dir + "/" + id,
                                              net.transport_for(id), cfg);
            net.add(id, rs->raft());
            nodes.push_back(std::move(rs));
        }
        for (auto& nd : nodes) nd->start();
    }

    ~Demo() { for (auto& n : nodes) if (n) n->stop(); }

    ReplicatedStore* by_id(const std::string& id) {
        for (size_t i = 0; i < ids.size(); ++i)
            if (ids[i] == id) return nodes[i].get();
        return nullptr;
    }

    ReplicatedStore* leader() {
        for (auto& n : nodes) if (n->is_leader()) return n.get();
        return nullptr;
    }

    ReplicatedStore* wait_leader(int ms = 3000) {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
        while (std::chrono::steady_clock::now() < deadline) {
            auto* l = leader();
            if (l) return l;
            std::this_thread::sleep_for(20ms);
        }
        return nullptr;
    }

    void show() {
        std::cout << std::left
                  << std::setw(6)  << "node"
                  << std::setw(12) << "role"
                  << std::setw(7)  << "term"
                  << std::setw(8)  << "log"
                  << std::setw(9)  << "commit"
                  << std::setw(8)  << "keys"
                  << "reachable\n";
        for (size_t i = 0; i < nodes.size(); ++i) {
            RaftStatus s = nodes[i]->status();
            bool up = net.can_reach(ids[i], ids[i]);
            std::cout << std::left
                      << std::setw(6)  << s.id
                      << std::setw(12) << role_name(s.role)
                      << std::setw(7)  << s.term
                      << std::setw(8)  << s.last_log_index
                      << std::setw(9)  << s.commit_index
                      << std::setw(8)  << nodes[i]->key_count()
                      << (up ? "yes" : "NO") << "\n";
        }
    }
};

void print_help() {
    std::cout <<
        "data:\n"
        "  put <key> <value>      write through the leader (waits for quorum)\n"
        "  get <key>              read from the leader\n"
        "  getfrom <node> <key>   read directly from one replica (eventual)\n"
        "  del <key>              delete through the leader\n"
        "\n"
        "cluster:\n"
        "  status                 show every node's role, term, log, commit\n"
        "  leader                 who is currently leading\n"
        "\n"
        "break things:\n"
        "  kill <node>            isolate a node completely\n"
        "  revive <node>          bring it back\n"
        "  partition <a,b> <c,d>  split the network into two groups\n"
        "  heal                   remove all faults\n"
        "  droprate <0.0-1.0>     randomly drop this fraction of messages\n"
        "\n"
        "  help / exit\n";
}

std::vector<std::string> split_csv(const std::string& s) {
    std::vector<std::string> out;
    std::stringstream ss(s);
    std::string item;
    while (std::getline(ss, item, ',')) if (!item.empty()) out.push_back(item);
    return out;
}

} // namespace

int main(int argc, char** argv) {
    std::string dir = "./raftcluster";
    int n = 5;
    bool sync = false;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--dir" && i + 1 < argc)        dir = argv[++i];
        else if (a == "--nodes" && i + 1 < argc) n = std::atoi(argv[++i]);
        else if (a == "--sync")                  sync = true;
        else if (a == "--help") {
            std::cout << "usage: " << argv[0]
                      << " [--dir PATH] [--nodes N] [--sync]\n";
            return 0;
        }
    }

    std::cout << "dynamodb-lite phase 2 — raft consensus\n"
              << "starting " << n << " replicas in " << dir << "...\n";

    Demo demo(dir, n, sync);
    auto* l = demo.wait_leader();
    if (l) std::cout << "leader elected: " << l->status().id
                     << " (term " << l->status().term << ")\n";
    else   std::cout << "no leader yet\n";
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

        if (cmd == "status") {
            demo.show();

        } else if (cmd == "leader") {
            auto* ldr = demo.leader();
            if (ldr) std::cout << ldr->status().id
                               << " (term " << ldr->status().term << ")\n";
            else std::cout << "no leader — cluster may lack a quorum\n";

        } else if (cmd == "put") {
            std::string k, v;
            if (!(iss >> k >> v)) { std::cout << "usage: put <key> <value>\n"; continue; }
            auto* ldr = demo.wait_leader(1500);
            if (!ldr) { std::cout << "no leader available\n"; continue; }
            auto t0 = std::chrono::steady_clock::now();
            bool ok = ldr->put(k, v, 2500);
            auto ms = std::chrono::duration<double, std::milli>(
                          std::chrono::steady_clock::now() - t0).count();
            if (ok) std::cout << "committed by " << ldr->status().id
                              << " in " << ms << "ms\n";
            else    std::cout << "NOT COMMITTED (no quorum, or leadership lost)\n";

        } else if (cmd == "get") {
            std::string k;
            if (!(iss >> k)) { std::cout << "usage: get <key>\n"; continue; }
            auto* ldr = demo.leader();
            if (!ldr) { std::cout << "no leader\n"; continue; }
            auto v = ldr->get(k, ReadMode::Strong);
            std::cout << (v ? *v : "(nil)") << "\n";

        } else if (cmd == "getfrom") {
            std::string id, k;
            if (!(iss >> id >> k)) { std::cout << "usage: getfrom <node> <key>\n"; continue; }
            auto* nd = demo.by_id(id);
            if (!nd) { std::cout << "no such node\n"; continue; }
            auto v = nd->get(k, ReadMode::Eventual);
            std::cout << id << ": " << (v ? *v : "(nil)") << "\n";

        } else if (cmd == "del") {
            std::string k;
            if (!(iss >> k)) { std::cout << "usage: del <key>\n"; continue; }
            auto* ldr = demo.wait_leader(1500);
            if (!ldr) { std::cout << "no leader\n"; continue; }
            std::cout << (ldr->del(k, 2500) ? "committed\n" : "NOT COMMITTED\n");

        } else if (cmd == "kill") {
            std::string id;
            if (!(iss >> id)) { std::cout << "usage: kill <node>\n"; continue; }
            demo.net.disconnect(id);
            std::cout << id << " isolated. watch 'status' for a new election.\n";

        } else if (cmd == "revive") {
            std::string id;
            if (!(iss >> id)) { std::cout << "usage: revive <node>\n"; continue; }
            demo.net.reconnect(id);
            std::cout << id << " reconnected — it will catch up on its own.\n";

        } else if (cmd == "partition") {
            std::string a, b;
            if (!(iss >> a >> b)) {
                std::cout << "usage: partition n0,n1 n2,n3,n4\n";
                continue;
            }
            auto ga = split_csv(a), gb = split_csv(b);
            demo.net.partition(ga, gb);
            std::cout << "partitioned " << ga.size() << " vs " << gb.size()
                      << ". only the side with a majority can commit.\n";

        } else if (cmd == "heal") {
            demo.net.heal();
            std::cout << "network healed.\n";

        } else if (cmd == "droprate") {
            double r = 0.0;
            iss >> r;
            demo.net.set_drop_rate(r);
            std::cout << "dropping " << (r * 100) << "% of messages\n";

        } else {
            std::cout << "unknown command: " << cmd << " (try 'help')\n";
        }
    }

    std::cout << "shutting down\n";
    return 0;
}
