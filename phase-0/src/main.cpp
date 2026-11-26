#include "store.h"
#include <chrono>
#include <iostream>
#include <sstream>
#include <string>

using namespace dynamolite;

namespace {

void print_help() {
    std::cout <<
        "commands:\n"
        "  put <key> <value...>   store a value (durable before it returns)\n"
        "  get <key>              read a value\n"
        "  del <key>              delete a key\n"
        "  keys [start] [end]     list keys, optionally in range [start, end)\n"
        "  scan                   list every key and value\n"
        "  stats                  show store statistics\n"
        "  compact                rewrite the log with only live records\n"
        "  bench <n>              time n sequential writes\n"
        "  help                   this message\n"
        "  exit                   close cleanly\n";
}

void cmd_bench(Store& store, int n) {
    using clock = std::chrono::steady_clock;
    auto t0 = clock::now();
    for (int i = 0; i < n; ++i) {
        store.put("bench:key:" + std::to_string(i), "value-" + std::to_string(i));
    }
    auto t1 = clock::now();

    double secs = std::chrono::duration<double>(t1 - t0).count();
    std::cout << n << " writes in " << secs << "s  ("
              << static_cast<long>(n / secs) << " writes/sec, "
              << (secs * 1e3 / n) << " ms/write)\n";
}

} // namespace

int main(int argc, char** argv) {
    std::string dir = "./data";
    Options opts;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--dir" && i + 1 < argc)      dir = argv[++i];
        else if (a == "--no-sync")             opts.sync_on_write = false;
        else if (a == "--help") {
            std::cout << "usage: " << argv[0] << " [--dir PATH] [--no-sync]\n";
            return 0;
        }
    }

    auto store = Store::open(dir, opts);
    if (!store) {
        std::cerr << "failed to open store at " << dir << "\n";
        return 1;
    }

    std::cout << "dynamo-lite phase 0  |  dir=" << dir
              << "  fsync=" << (opts.sync_on_write ? "on" : "off") << "\n";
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
            while (iss >> word) {
                if (!value.empty()) value += " ";
                value += word;
            }
            uint64_t seq = store->put(key, value);
            if (seq) std::cout << "ok (seq " << seq << ")\n";
            else     std::cout << "ERROR: write failed\n";

        } else if (cmd == "get") {
            std::string key;
            if (!(iss >> key)) { std::cout << "usage: get <key>\n"; continue; }
            auto v = store->get(key);
            if (v) std::cout << *v << "\n";
            else   std::cout << "(nil)\n";

        } else if (cmd == "del") {
            std::string key;
            if (!(iss >> key)) { std::cout << "usage: del <key>\n"; continue; }
            std::cout << (store->del(key) ? "deleted\n" : "(nil)\n");

        } else if (cmd == "keys") {
            std::string start, end;
            iss >> start >> end;
            auto ks = store->keys(start, end);
            for (const auto& k : ks) std::cout << k << "\n";
            std::cout << "(" << ks.size() << " keys)\n";

        } else if (cmd == "scan") {
            for (const auto& k : store->keys()) {
                auto v = store->get(k);
                std::cout << k << " = " << (v ? *v : "") << "\n";
            }

        } else if (cmd == "stats") {
            Stats s = store->stats();
            std::cout << "live_keys   " << s.live_keys   << "\n"
                      << "log_records " << s.log_records << "\n"
                      << "log_bytes   " << s.log_bytes   << "\n"
                      << "last_seq    " << s.last_seq    << "\n"
                      << "puts        " << s.puts        << "\n"
                      << "deletes     " << s.deletes     << "\n"
                      << "gets        " << s.gets        << "\n"
                      << "compactions " << s.compactions << "\n";

        } else if (cmd == "compact") {
            size_t before = store->stats().log_bytes;
            if (store->compact()) {
                std::cout << "compacted: " << before << " -> "
                          << store->stats().log_bytes << " bytes\n";
            } else {
                std::cout << "ERROR: compaction failed\n";
            }

        } else if (cmd == "bench") {
            int n = 1000;
            iss >> n;
            cmd_bench(*store, n);

        } else {
            std::cout << "unknown command: " << cmd << " (try 'help')\n";
        }
    }

    store->close();
    std::cout << "closed cleanly\n";
    return 0;
}
