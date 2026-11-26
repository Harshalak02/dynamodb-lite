# dynamo-lite — Phase 0: durable single-node storage

A crash-safe key-value store in C++17. This is the foundation the rest of the
project is built on: partitioning (Phase 1), per-partition Raft replication
(Phase 2), failure recovery (Phase 3), partition splitting (Phase 4), and
admission control (Phase 5).

Phase 0 has no networking and no replication. It does one thing, and does it
without lying: **if a write returns success, that write survives a crash.**

---

## Build and run

Requires a C++17 compiler and CMake 3.16+.

```bash
# Ubuntu / Debian / WSL
sudo apt install build-essential cmake

# macOS
xcode-select --install && brew install cmake
```

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

./build/dltest      # 48 correctness tests
./build/dlcrash     # SIGKILL durability test
./build/dlcli       # interactive shell
```

Or run both test binaries through CTest:

```bash
cd build && ctest --output-on-failure
```

### Using the CLI

```
$ ./build/dlcli --dir ./data
dynamo-lite phase 0  |  dir=./data  fsync=on

> put user:1 Aditya
ok (seq 1)
> put user:2 Riya
ok (seq 2)
> get user:1
Aditya
> keys user: user:3
user:1
user:2
(2 keys)
> stats
live_keys   2
log_records 2
log_bytes   62
> exit
```

Flags: `--dir PATH` (data directory), `--no-sync` (disable fsync — faster,
weaker guarantee).

**Try the recovery yourself.** Start the CLI, write some keys, then kill it from
another terminal with `kill -9 <pid>` instead of typing `exit`. Restart it and
run `scan`. Everything you saw an `ok` for will be there. That's the whole
promise, and you can verify it by hand in thirty seconds.

---

## The write path

```
  client
    |
    |  put("user:1", "Aditya")
    v
  +---------------------------------------------------+
  |  1. encode record  (crc32 + seq + op + key + val) |
  |  2. write() to wal.log        <- bytes to kernel  |
  |  3. fsync()                   <- bytes to disk    |  DURABLE HERE
  |  4. apply to in-memory map    <- now readable     |
  |  5. return seq to client      <- "ok"             |
  +---------------------------------------------------+
           |                            |
           v                            v
      wal.log (disk)              std::map (RAM)
```

The ordering is the whole design. Durability is established at step 3, before
the data is visible at step 4 and before the client is told "ok" at step 5.

Reverse steps 2 and 4 and you get a **lost acknowledged write**: the client was
told the write succeeded, and then it vanished. That is the single worst bug
class a storage system can have, and essentially every durability mechanism in
every database exists to prevent it.

The in-memory map holds nothing the log doesn't. It is pure derived state —
delete the process, replay the log, get the identical map back. That property is
what makes Phase 2 work: a follower node rebuilds the same state by replaying
the same records.

---

## Why each design decision

### Why append-only?

Two reasons, and the second matters more than the first.

1. **Speed.** Sequential writes beat random writes by a wide margin on spinning
   disks (no seek) and on SSDs (no read-modify-write of a flash page).

2. **Bounded damage.** We never mutate existing bytes, so a crash can only ever
   corrupt the *tail* of the file. Everything before the tail is intact by
   construction. Recovery becomes "read forward until something looks wrong,
   then stop" — a few dozen lines instead of a repair tool.

### Why checksum every record?

Bits flip. On the wire, in RAM, on disk. A record can come back from a
*successful* read and be silently wrong. The DynamoDB paper calls these "silent
data errors" and checksums every layer of the request path.

A checksum can only **detect** corruption, never repair it. Detection is still
the point: in Phase 2, a node that catches its own corrupt record fetches a
clean copy from a replica. You cannot repair what you cannot notice.

### Why is a torn tail different from mid-file corruption?

- **Torn tail** — the process died mid-append. The client never received an ack
  for that operation, so discarding it is *correct*. We truncate and move on.
- **Bad checksum mid-file** — bytes that were fully written are now wrong. This
  is real damage. On a single node we stop, because serving corrupt data is
  worse than serving less data. With replicas, this becomes a repair trigger.

`test_torn_write_at_tail` and `test_corruption_detected` cover both.

### Why is the length field bounds-checked before the checksum?

A corrupt `val_len` could claim a record is 4 GB long. If we trusted it and read
that far, we'd walk off the end of the buffer. Never let a disk-controlled or
attacker-controlled length drive a read. Validate the length, *then* verify the
checksum.

### Why `std::map` and not `unordered_map`?

Hashing would be faster today. But Phase 1 partitions own **contiguous key
ranges**, and splitting a hot partition means finding its midpoint. Both need
sorted iteration. Choosing the ordered container now avoids a rewrite in three
weeks. `keys("cat", "fan")` in `test_range_scan` is exactly the operation a
partition boundary lookup will use.

### Why store tombstones instead of erasing?

The log is append-only, so we can't reach back and scribble out an old PUT. A
DELETE is appended as a marker; replay applies records in order, so the tombstone
overrides the earlier value.

We log a tombstone even for keys that don't exist. It costs a record, but it
keeps the log a complete history of every operation accepted. In Phase 2, that
history is what ships to followers — a follower that silently skipped a no-op
delete would diverge from the leader's sequence numbering.

### Why compaction?

Overwrite the same key 50 times and the log holds 50 records for 1 live key.
Those dead bytes get re-read on every startup, forever. Compaction rewrites the
log with one record per live key.

The mechanism matters as much as the goal: write to a temp file, `fsync` it,
then `rename()` over the original. `rename()` within a filesystem is atomic, so
a crash mid-compaction leaves either the entirely-old log or the entirely-new
one — never a mixture. Measured: **15,900 bytes → 320 bytes**, 500 records → 10.

This is also a preview of Raft log compaction in Phase 3. Same problem, same
shape of solution.

### Why `seq` when file position already implies order?

Not needed on a single node. Needed badly in Phase 2, where followers say "I
have everything through seq 4712" and leaders ship everything after it. Eight
bytes now, no format migration later.

### Why `fsync` the parent directory?

`fsync` on a file makes its *contents* durable, not its *directory entry*.
Without `fsync_parent_dir`, a crash can leave a durable file that has no name.

---

## Measured results

**Durability under SIGKILL** (`./build/dlcrash`) — 500 acknowledged writes,
process killed mid-stream, zero lost in both modes:

```
fsync=on    acked 500   recovered 500   lost 0   PASS
fsync=off   acked 500   recovered 500   lost 0   PASS
```

**The fsync cost** (`bench 2000` in the CLI):

| mode | throughput | per write |
|---|---|---|
| fsync on | 9,427 writes/sec | 0.106 ms |
| fsync off | 1,016,229 writes/sec | 0.001 ms |

**~108x.** That single number is the durability/performance tradeoff, and it's
why real databases expose it as a knob rather than picking for you.

### An important caveat about what the crash test proves

SIGKILL kills a **process**, not a **machine**. Data that reached the kernel page
cache via `write()` survives a process death, because the kernel is still running
and flushes it later. So the test passes even with fsync off.

That isn't a flaw in the test — it's the actual distinction:

- **process crash** (SIGKILL, segfault, OOM killer) → `write()` is sufficient
- **machine crash** (power loss, kernel panic) → only `fsync()` is sufficient

Testing true power loss needs real hardware or a VM you can hard-reset. Stating
the limit is better than pretending the test covers it.

---

## Test coverage

`./build/dltest` — 48 assertions:

| test | what it proves |
|---|---|
| `test_crc_sanity` | CRC-32 matches the standard check value `0xCBF43926` |
| `test_record_roundtrip` | encode/decode is lossless; truncation and corruption are distinguished |
| `test_basic_operations` | put/get/del/overwrite; empty value ≠ absent key |
| `test_recovery_after_clean_close` | overwrites and tombstones survive restart |
| `test_torn_write_at_tail` | partial record discarded; store still writable after |
| `test_corruption_detected` | mid-file bit flip halts replay instead of serving bad data |
| `test_compaction` | log shrinks, newest values kept, compacted log replays |
| `test_range_scan` | sorted keys, half-open `[start, end)` ranges |
| `test_concurrent_writers` | 8 threads × 200 writes, dense sequence numbers, clean replay |

`./build/dlcrash` — fork + SIGKILL, both fsync modes.

---

## Known limits (deliberate, and fixed in later phases)

- **Everything is in RAM.** All values live in the map. Real engines keep only an
  index in memory (Bitcask) or use a B-tree / LSM-tree so neither has to fit.
  The log format and write path don't change when we swap this out.
- **Replay reads the whole log into memory.** Fine at this size; should stream.
- **Compaction blocks writes.** Production engines do it on a background thread.
  "Compaction pauses" are a well-known operational problem.
- **One global mutex.** Every write serializes. Phase 1 fixes this naturally by
  giving each partition its own lock.
- **No networking.** Phase 1.

---

## File layout

```
include/
  crc32.h      checksum interface
  record.h     on-disk record format (the file format spec lives here)
  wal.h        write-ahead log
  store.h      KV store — read the comment block, it's the architecture
src/
  crc32.cpp    table-driven CRC-32
  record.cpp   endian-explicit encode/decode
  wal.cpp      POSIX I/O, fsync, replay, atomic compaction swap
  store.cpp    write path, recovery, compaction policy
  main.cpp     interactive CLI
tests/
  test_store.cpp   correctness suite
  crash_test.cpp   fork + SIGKILL durability test
```

Start with `include/store.h` — the comment block at the top is the map.

---

## Things an interviewer will probe

Worth being able to answer these cold, since they're the natural questions:

1. **Why write the log before updating memory?** Because the reverse order can
   acknowledge a write that then disappears.
2. **What's the difference between `write()` and `fsync()`?** `write()` reaches
   the kernel page cache. `fsync()` reaches the physical device. A process crash
   only needs the first; a power cut needs the second.
3. **Why is a torn tail safe to discard?** It was never acknowledged.
4. **What does a checksum buy you if it can't repair anything?** Detection,
   which is what lets a replicated system trigger repair from a peer.
5. **Why is `rename()` the right way to swap a file?** It's atomic within a
   filesystem — you get all of the old or all of the new, never half.
6. **What's your throughput and why?** ~9.4k writes/sec with fsync, ~1M without;
   the gap is the disk round-trip.

---

## Next: Phase 1 — partitioning

Split the keyspace into contiguous ranges, put each range in its own `Store`,
and add a router that maps key → partition → node. The `keys(start, end)` range
scan already built here is the primitive that makes it work.
