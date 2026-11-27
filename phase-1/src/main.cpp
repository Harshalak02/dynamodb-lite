#include "cluster.h"

#include <chrono>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>

using namespace dynamolite;

namespace {

void print_help() {
    std::cout <<
        "data commands (all go through the router):\n"
        "  put <key> <value...>    store a value\n"
        "  get <key>               read a value\n"
        "  del <key>               delete a key\n"
        "  scan [start] [end]      list keys across all partitions\n"
        "  fill <n> [prefix]       insert n keys for experimenting\n"
        "\n"
        "cluster commands:\n"
        "  partitions              show the partition map\n"
        "  nodes                   show nodes and what they host\n"
        "  route <key>             show where a key routes, without touching it\n"
        "  split [id]              split a partition (default: the largest)\n"
        "  verify                  check the keyspace is perfectly tiled\n"
        "  routerstats             cache hits / misses / redirects\n"
        "  bench <n>               time n writes through the router\n"
        "\n"
        "  help                    this message\n"
        "  exit                    close cleanly\n";
}

void show_partitions(Cluster& c) {
    auto parts = c.meta()->all();
    std::cout << "epoch " << c.meta()->epoch() << ", "
              << parts.size() << " partition(s)\n";
    std::cout << std::left
              << std::setw(6)  << "id"
              << std::setw(10) << "node"
              << std::setw(8)  << "keys"
              << "range\n";
    for (const auto& p : parts) {
        size_t keys = 0;
        Node* n = c.node(p.node_id);
        if (n) { Partition* pp = n->find(p.id); if (pp) keys = pp->key_count(); }
        std::cout << std::left
                  << std::setw(6)  << p.id
                  << std::setw(10) << p.node_id
                  << std::setw(8)  << keys
                  << p.range.to_string() << "\n";
    }
}

void show_nodes(Cluster& c) {
    for (const auto& nid : c.node_ids()) {
        Node* n = c.node(nid);
        if (!n) continue;
        std::cout << nid << ": " << n->partition_count() << " partition(s), "
                  << n->total_keys() << " keys  [";
        bool first = true;
        for (auto pid : n->partition_ids()) {
            if (!first) std::cout << " ";
            std::cout << "p" << pid;
            first = false;
        }
        std::cout << "]\n";
    }
}

void cmd_bench(Router& r, int n, const std::string& prefix) {
    using clock = std::chrono::steady_clock;
    auto t0 = clock::now();
    for (int i = 0; i < n; ++i) {
        r.put(prefix + std::to_string(i), "value-" + std::to_string(i));
    }
    auto t1 = clock::now();
    double secs = std::chrono::duration<double>(t1 - t0).count();
    std::cout << n << " writes in " << secs << "s  ("
              << static_cast<long>(n / secs) << " writes/sec)\n";
}

} // namespace

int main(int argc, char** argv) {
    std::string dir = "./cluster";
    int num_nodes = 3;
    Options opts;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--dir" && i + 1 < argc)        dir = argv[++i];
        else if (a == "--nodes" && i + 1 < argc) num_nodes = std::atoi(argv[++i]);
        else if (a == "--no-sync")               opts.sync_on_write = false;
        else if (a == "--help") {
            std::cout << "usage: " << argv[0]
                      << " [--dir PATH] [--nodes N] [--no-sync]\n";
            return 0;
        }
    }

    auto cluster = Cluster::create(dir, num_nodes, opts);
    if (!cluster) {
        std::cerr << "failed to create cluster at " << dir << "\n";
        return 1;
    }

    Router* r = cluster->router();

    std::cout << "dynamodb-lite phase 1  |  dir=" << dir
              << "  nodes=" << num_nodes
              << "  fsync=" << (opts.sync_on_write ? "on" : "off") << "\n";
    std::cout << cluster->meta()->partition_count()
              << " partition(s), " << cluster->total_keys() << " keys\n";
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
            std::string key, value, word;
            if (!(iss >> key)) { std::cout << "usage: put <key> <value>\n"; continue; }
            while (iss >> word) { if (!value.empty()) value += " "; value += word; }
            uint64_t seq = 0;
            if (r->put(key, value, &seq)) {
                auto info = r->route(key);
                std::cout << "ok (seq " << seq;
                if (info) std::cout << ", partition " << info->id
                                    << " on " << info->node_id;
                std::cout << ")\n";
            } else {
                std::cout << "ERROR: write failed\n";
            }

        } else if (cmd == "get") {
            std::string key;
            if (!(iss >> key)) { std::cout << "usage: get <key>\n"; continue; }
            std::string v; bool found = false;
            if (r->get(key, &v, &found)) std::cout << (found ? v : "(nil)") << "\n";
            else std::cout << "ERROR: read failed\n";

        } else if (cmd == "del") {
            std::string key;
            if (!(iss >> key)) { std::cout << "usage: del <key>\n"; continue; }
            bool existed = false;
            if (r->del(key, &existed)) std::cout << (existed ? "deleted\n" : "(nil)\n");
            else std::cout << "ERROR: delete failed\n";

        } else if (cmd == "scan") {
            std::string start, end;
            iss >> start >> end;
            auto ks = r->scan(start, end);
            for (const auto& k : ks) std::cout << k << "\n";
            std::cout << "(" << ks.size() << " keys)\n";

        } else if (cmd == "fill") {
            int n = 100;
            std::string prefix = "key";
            iss >> n >> prefix;
            if (prefix.empty()) prefix = "key";
            for (int i = 0; i < n; ++i) {
                char buf[64];
                std::snprintf(buf, sizeof(buf), "%s%05d", prefix.c_str(), i);
                r->put(buf, "v" + std::to_string(i));
            }
            std::cout << "inserted " << n << " keys\n";

        } else if (cmd == "partitions") {
            show_partitions(*cluster);

        } else if (cmd == "nodes") {
            show_nodes(*cluster);

        } else if (cmd == "route") {
            std::string key;
            if (!(iss >> key)) { std::cout << "usage: route <key>\n"; continue; }
            auto info = r->route(key);
            if (info) {
                std::cout << key << " -> partition " << info->id
                          << " " << info->range.to_string()
                          << " on " << info->node_id << "\n";
            } else {
                std::cout << "no partition owns that key (map is empty?)\n";
            }

        } else if (cmd == "split") {
            PartitionId pid = 0;
            iss >> pid;
            SplitResult sr = pid ? cluster->split(pid) : cluster->split_largest();
            if (sr.ok) {
                std::cout << "split partition " << sr.original_id
                          << " at '" << sr.midpoint << "'\n"
                          << "  new partition " << sr.new_id
                          << " on " << sr.target_node
                          << ", moved " << sr.keys_moved << " keys\n";
            } else {
                std::cout << "split failed: " << sr.error << "\n";
            }

        } else if (cmd == "verify") {
            std::string err = cluster->meta()->verify();
            if (err.empty()) {
                std::cout << "OK: keyspace is perfectly tiled across "
                          << cluster->meta()->partition_count() << " partition(s)\n";
            } else {
                std::cout << "BROKEN: " << err << "\n";
            }

        } else if (cmd == "routerstats") {
            RouterStats s = r->stats();
            std::cout << "requests     " << s.requests     << "\n"
                      << "cache_hits   " << s.cache_hits   << "\n"
                      << "cache_misses " << s.cache_misses << "\n"
                      << "hit_rate     " << (s.hit_rate() * 100.0) << "%\n"
                      << "redirects    " << s.redirects    << "\n"
                      << "refreshes    " << s.refreshes    << "\n"
                      << "failed       " << s.failed       << "\n"
                      << "cached_epoch " << r->cached_epoch()
                      << " (metadata epoch " << cluster->meta()->epoch() << ")\n";

        } else if (cmd == "bench") {
            int n = 1000;
            std::string prefix = "bench:";
            iss >> n >> prefix;
            cmd_bench(*r, n, prefix);

        } else {
            std::cout << "unknown command: " << cmd << " (try 'help')\n";
        }
    }

    cluster->close();
    std::cout << "closed cleanly\n";
    return 0;
}
