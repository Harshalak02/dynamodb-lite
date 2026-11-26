// The durability test that actually counts.
//
// A storage engine's core promise is narrow and absolute:
//
//     if put() returned success, that write survives a crash.
//
// Everything else is performance. This program tries to break that promise.
//
// HOW IT WORKS
//   1. fork() a child that opens the store and writes keys in a tight loop.
//   2. After each put() RETURNS, the child reports the sequence number to the
//      parent over a pipe, using a raw write() syscall — no stdio, no buffering.
//      If the parent read seq N, then put() for key N definitely returned, which
//      means fsync() definitely completed.
//   3. The parent kills the child with SIGKILL once it has collected enough acks.
//      SIGKILL cannot be caught, blocked, or handled. No destructors run, no
//      buffers flush, no cleanup happens. The process simply ceases.
//   4. The parent reopens the store and demands every acknowledged key back.
//
// Any missing key is a lost acknowledged write — the worst bug a database can
// have, and the reason the write path is ordered log-then-fsync-then-apply.
//
// A NOTE ON WHAT SIGKILL DOES AND DOESN'T PROVE:
// SIGKILL kills a PROCESS, not a MACHINE. Data that reached the kernel's page
// cache via write() survives, because the kernel is still running and will
// flush it later. So this test passes even with fsync disabled.
//
// That is not a flaw in the test; it is the actual distinction:
//   - process crash (SIGKILL, segfault, OOM kill)  -> write() is enough
//   - machine crash (power loss, kernel panic)     -> only fsync() is enough
//
// We run both modes below to make the difference visible. Testing true power
// loss requires either real hardware or a VM you can hard-reset; noting the
// limit honestly is better than pretending the test covers it.

#include "store.h"

#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include <signal.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>

using namespace dynamolite;

namespace {

void rm_rf(const std::string& dir) {
    std::string cmd = "rm -rf '" + dir + "'";
    if (std::system(cmd.c_str()) != 0) { /* ignore */ }
}

struct Result {
    uint64_t acked     = 0;
    uint64_t recovered = 0;
    uint64_t missing   = 0;
    bool     ok        = false;
};

Result run_crash_round(const std::string& dir, bool sync_on_write,
                       uint64_t kill_after_acks) {
    rm_rf(dir);
    Result res;

    int pipefd[2];
    if (::pipe(pipefd) != 0) {
        std::perror("pipe");
        return res;
    }

    pid_t pid = ::fork();
    if (pid < 0) {
        std::perror("fork");
        return res;
    }

    // ---------------- CHILD: write until killed ----------------
    if (pid == 0) {
        ::close(pipefd[0]);

        Options opts;
        opts.sync_on_write = sync_on_write;
        opts.compact_threshold_bytes = 0;   // no compaction noise during the test

        auto store = Store::open(dir, opts);
        if (!store) ::_exit(1);

        for (uint64_t i = 1; ; ++i) {
            std::string key = "crashkey" + std::to_string(i);
            std::string val = "value" + std::to_string(i);

            uint64_t seq = store->put(key, val);
            if (seq == 0) ::_exit(2);

            // Report the ack with a raw syscall. Using printf here would buffer
            // and the SIGKILL would destroy the buffer, making us think writes
            // were acknowledged that the "client" never actually saw.
            if (::write(pipefd[1], &i, sizeof(i)) != sizeof(i)) ::_exit(3);
        }
        ::_exit(0);  // unreachable
    }

    // ---------------- PARENT: collect acks, then kill ----------------
    ::close(pipefd[1]);

    uint64_t last_acked = 0, count = 0, val = 0;
    while (count < kill_after_acks) {
        ssize_t n = ::read(pipefd[0], &val, sizeof(val));
        if (n != sizeof(val)) break;
        last_acked = val;
        count++;
    }

    ::kill(pid, SIGKILL);
    int status = 0;
    ::waitpid(pid, &status, 0);
    ::close(pipefd[0]);

    res.acked = last_acked;

    if (!WIFSIGNALED(status) || WTERMSIG(status) != SIGKILL) {
        std::cout << "    (warning: child did not die by SIGKILL as expected)\n";
    }

    // ---------------- VERIFY ----------------
    // Recovery happens inside Store::open — replaying the log is the entire
    // repair procedure.
    Options ropts;
    ropts.sync_on_write = sync_on_write;
    ropts.compact_threshold_bytes = 0;

    auto store = Store::open(dir, ropts);
    if (!store) {
        std::cout << "    FATAL: store would not reopen after crash\n";
        return res;
    }

    for (uint64_t i = 1; i <= last_acked; ++i) {
        auto v = store->get("crashkey" + std::to_string(i));
        if (v && *v == "value" + std::to_string(i)) {
            res.recovered++;
        } else {
            res.missing++;
            if (res.missing <= 3) {
                std::cout << "    LOST: crashkey" << i << "\n";
            }
        }
    }

    res.ok = (res.missing == 0);
    store->close();
    rm_rf(dir);
    return res;
}

void report(const char* label, const Result& r) {
    std::cout << "  " << label << "\n"
              << "    acknowledged to client : " << r.acked << "\n"
              << "    recovered after SIGKILL: " << r.recovered << "\n"
              << "    LOST                   : " << r.missing << "\n"
              << "    -> " << (r.ok ? "PASS  no acknowledged write was lost"
                                    : "FAIL  acknowledged writes went missing")
              << "\n\n";
}

} // namespace

int main(int argc, char** argv) {
    uint64_t acks = 500;
    if (argc > 1) acks = std::strtoull(argv[1], nullptr, 10);

    std::cout << "==========================================================\n"
              << " crash test: SIGKILL a live writer, then demand the data\n"
              << " (killing after " << acks << " acknowledged writes)\n"
              << "==========================================================\n\n";

    std::cout << "[1/2] fsync ON  — the durability configuration\n";
    Result sync_result = run_crash_round("/tmp/dl_crash_sync", true, acks);
    report("fsync=on", sync_result);

    std::cout << "[2/2] fsync OFF — survives process death, NOT power loss\n";
    Result nosync_result = run_crash_round("/tmp/dl_crash_nosync", false, acks);
    report("fsync=off", nosync_result);

    std::cout << "----------------------------------------------------------\n";
    std::cout << "Both modes pass a SIGKILL because the kernel page cache\n"
                 "outlives the process. The gap between them only appears on\n"
                 "real power loss, which this test cannot simulate.\n";
    std::cout << "----------------------------------------------------------\n";

    bool all_ok = sync_result.ok && nosync_result.ok &&
                  sync_result.acked > 0 && nosync_result.acked > 0;
    std::cout << (all_ok ? "\nOVERALL: PASS\n" : "\nOVERALL: FAIL\n");
    return all_ok ? 0 : 1;
}
