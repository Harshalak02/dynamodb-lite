# dynamodb-lite — Phase 3: per-partition Raft and snapshotting

Phases 1 and 2 are now composed. Every partition is its own independent Raft
group of three replicas, and a router finds the right group's leader for each
key. On top of that, each group's log compacts itself with snapshots, so no
log grows forever.

This is the architecture the DynamoDB paper describes: a table split into
partitions, each partition replicated and kept consistent by its own consensus
group (the paper uses multi-Paxos; we use Raft, same role), with hundreds of
such groups running in parallel.

Phase 0's storage engine and Phase 2's Raft core are reused unchanged. The new
work is the glue that makes many groups run at once, plus the snapshot machinery.

---

## Build and run

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

./build/dltest_snapshot   # 44  — snapshot & log-compaction unit tests
./build/dltest_raft       # 65  — Phase 2 consensus (regression, still green)
./build/dltest_cluster    # 30  — per-partition groups + end-to-end snapshotting
./build/dldemo            # interactive replicated cluster
```

### See the whole phase in one screen

```
$ ./build/dldemo --snapshot-every 50
3 nodes, replication factor 3, snapshot every 50 entries
partition 1 leader: n0

> fill 200
committed 200/200
> status
partition 1  [-inf, +inf)
   n0   Leader    term=1  logidx=201  entries_on_disk=1   keys=200
   n1   Follower  term=1  logidx=201  entries_on_disk=50  keys=200
   n2   Follower  term=1  logidx=201  entries_on_disk=1   keys=199

> killnode n0
> put afterkill value
committed in 442ms
> status
   n0   Leader    term=1  logidx=201  entries_on_disk=1  keys=200  [NODE DOWN]
   n1   Follower  term=2  logidx=203  entries_on_disk=2  keys=200
   n2   Leader    term=2  logidx=203  entries_on_disk=3  keys=201
```

Two things to notice, and they are the whole phase:

- **`logidx=201` but `entries_on_disk=1`.** 200 writes, but the log physically
  holds one entry. Snapshots compacted the rest away. The log is not growing
  forever.
- **n0 still says `Leader` while marked `[NODE DOWN]`, and n2 took over at
  term 2.** The partitioned-away leader still believes it leads — and cannot
  commit, so the client routes around it. Same split-brain safety as Phase 2,
  now per partition.

---

## Architecture

```
   client
     │  put("k","v")
     ▼
 route by key ──► partition 7's Raft group        partition 12's Raft group
                  ┌───────────────────┐           ┌───────────────────┐
                  │ n0 LEADER          │           │ n1 LEADER          │
                  │ n1 follower        │           │ n2 follower        │
                  │ n2 follower        │           │ n3 follower        │
                  └───────────────────┘           └───────────────────┘
                  commits independently            commits independently,
                                                   possibly a different leader

   one physical node (say n1) is simultaneously:
      follower of partition 7's group
      LEADER  of partition 12's group
   each group runs its own election timer and replication threads
```

| file | responsibility | status |
|---|---|---|
| `snapshot.h/.cpp` | persist/load a state-machine image atomically | **new** |
| `raft_log.*` | log now has a floating base so a prefix can be compacted | **extended** |
| `raft.*` | snapshotting, `InstallSnapshot`, restore-on-restart | **extended** |
| `group_network.*` | fault-injectable network addressed by (partition, node) | **new** |
| `replica_node.*` | a server hosting many partition-replicas | **new** |
| `replicated_cluster.*` | placement map + routing to the right group's leader | **new** |
| everything else | Phase 0 storage, Phase 2 Raft RPCs | unchanged |

---

## The two ideas this phase adds

### 1. One Raft group per partition — why, and why not one big group

You could replicate the whole database through a single Raft log. DynamoDB does
not, and neither do we, for one reason: **parallelism**.

With one group, every write in the entire system serializes through one leader
and one log. A write storm on one hot key range stalls every other key range,
because they all wait behind the same log. With one group *per partition*,
hundreds of leaders commit in parallel, each handling only its own slice. Traffic
to partition 7 never touches partition 12's latency.

The cost is that a message is no longer addressed to a node — it is addressed to
a **(partition, node) pair**: "the replica of partition 7 living on n1". A single
node hosts replicas of many partitions and can be leader of one while a follower
of another, all at once. `GroupNetwork` carries that addressing, and its fault
injector works at the same granularity: a test can kill *one partition's replica
on one node* while every other group keeps running — the exact partial failure a
real cluster sees and a single-group model cannot even express.

### 2. Snapshotting — why the log must compact

Without snapshots the Raft log grows forever. Every put, delete, and overwrite
stays in the log until the end of time, because a replica rebuilds its state by
replaying all of it. A key written a million times leaves a million entries for
one live value. Startup has to chew through every one, and a new replica has to
be shipped every one to catch up.

A snapshot captures "here is the entire state as of log index N", after which
every entry at or before N is dead weight and gets discarded. This is the Raft
paper's answer to log compaction (§7) — and the exact same problem Phase 0's WAL
compaction solved, one layer up.

The subtle part is the index arithmetic. The Raft log used to be "index *i* is at
position *i*−1" in a plain vector. After a prefix is compacted, the log has a
*floating base*: `entries_[0]` now holds log index `base_index_ + 1`. Every
lookup — `term_at`, `entry_at`, `entries_from` — had to be rewritten to go
through that base. The `test_snapshot` suite (44 assertions) hammers exactly
this, because every off-by-one here is a corrupted log.

### InstallSnapshot — catching up a follower whose entries are gone

When a follower falls so far behind that the entries it needs have already been
compacted out of the leader's log, the leader cannot send them — they are gone.
So it ships the whole snapshot instead (`InstallSnapshot`), and the follower
installs it wholesale and resumes from there. `test_install_snapshot...` isolates
a follower, writes 100 keys past a compaction point, reconnects it, and asserts
it catches up to all 100 — which only works because the snapshot, not the log,
carried it.

---

## The bug worth telling the interviewer about

The hard bug in this phase was **restart recovery with two durable records of
state**. Each replica has two: the Raft snapshot (state through index N) *and*
the Store's own Phase 0 WAL (the complete applied state). On restart, both tried
to rebuild the state machine, and my first version had the snapshot-restore
*wipe* the Store and reinstall the older snapshot — throwing away every write the
Store had applied and durably logged after the snapshot but before the crash.
The test showed it immediately: 80 keys written, only some recovered, and one
replica's log carrying 236 records of tombstone bloat from the wipe-and-reinstall.

The fix is a precise recovery ordering: the Store's WAL has already recovered the
full pre-crash state by the time snapshots are enabled, so restore must *not*
wipe it. The snapshot's index/term are used only as bookkeeping — to tell Raft
how far its state machine already reflects — and the log tail is re-applied
idempotently so the in-memory applied view matches what the Store already holds.
After the fix, all three replicas recover cleanly: `recovered 80 records, 80 live
keys` across the board, no bloat.

This is the kind of thing that only shows up when two durability mechanisms meet,
and it is exactly the sort of detail a live demo or a sharp interviewer probes.

---

## Measured results

**139 tests across three suites, stable across repeated runs.**

```
dltest_snapshot   44 passed    log compaction, index arithmetic, restart
dltest_raft       65 passed    Phase 2 consensus — no regression from the log changes
dltest_cluster    30 passed    per-partition groups, snapshotting, InstallSnapshot
```

From the cluster suite's own output:

```
=== snapshots keep the Raft log from growing forever ===
  last index=121, entries physically in log=1
=== a far-behind follower catches up via InstallSnapshot ===
  returning follower now holds 100 keys
```

121 logical writes, 1 entry physically on disk. A follower 100 entries behind,
caught up by snapshot.

---

## Test coverage

### `dltest_snapshot` — the risky index arithmetic, in isolation
| test | what it proves |
|---|---|
| snapshot round trip | save/load is lossless, binary-safe |
| corrupt snapshot rejected | a bad checksum loads as absent, never as wrong state |
| uncompacted log unchanged | the Phase 2 behavior is preserved when nothing compacts |
| compaction drops prefix | `term_at` at the boundary returns `base_term` — the consistency check needs it |
| compaction survives restart | base loads before the log, indices still line up, log still appendable |
| reset_to_base | installing a far-ahead snapshot rebases the whole log |

### `dltest_cluster` — the composed system
| test | what it proves |
|---|---|
| cluster forms one group | a table starts as one replicated partition and elects a leader |
| replicated put/get | writes replicate; all 3 replicas converge to identical state |
| node failure tolerated | losing the leader's node re-elects and keeps serving (2 of 3) |
| independent groups | one dead replica doesn't stop its group; failures stay local |
| snapshotting compacts log | 120 writes, log physically far shorter, data still correct |
| snapshot survives restart | recovers from snapshot + tail, no bloat, all keys intact |
| InstallSnapshot catch-up | a follower past the compaction point catches up via snapshot |
| concurrent writes | 4 threads, all committed, all replicas converge |

---

## Known limits (deliberate, next phases)

- **Splitting under replication isn't here yet.** The cluster starts as one
  group; you can't yet split a replicated partition into two groups and move
  half the data. That's Phase 4 — it has to coordinate data movement across two
  Raft groups, which is genuinely harder than the Phase 1 single-copy split.
- **Strong reads still aren't fully linearizable.** Same gap as Phase 2: a
  partitioned leader can believe it leads for up to one election timeout. A read
  barrier (confirm leadership with a heartbeat round) closes it.
- **In-process transport only.** `GroupNetwork` delivers by direct call. The
  `Transport` interface is unchanged, so a TCP version drops in without the Raft
  or cluster code noticing.
- **Snapshot restore is wipe-and-reinstall.** Correct, but O(state size). A real
  system diffs. Fine at this scale.
- **No automatic hot-partition splitting, no admission control.** Phases 4 and 5.

---

## Things an interviewer will probe

1. **Why one Raft group per partition instead of one for the whole table?**
   Parallelism — one hot partition's consensus traffic must not bottleneck every
   other key range.
2. **What does a node actually host?** Replicas of many partitions at once,
   leader of some and follower of others, each group independent.
3. **Why do you need snapshots?** Otherwise the log grows forever; replay and
   catch-up cost grows without bound.
4. **What's `base_index` for?** So a compacted log can still answer index
   queries — the first live entry isn't at position 0 of the file anymore.
5. **When does a leader send a snapshot instead of log entries?** When the entry
   a follower needs has already been compacted away.
6. **What was the hardest bug?** Restart recovery when the snapshot and the
   store's own WAL both describe state — and why restore must not wipe the store.

---

## Next: Phase 4 — splitting under replication

Split a replicated partition into two Raft groups and move half the data across,
without losing a key or an acknowledged write, while both groups stay available.
Then automatic hot-partition detection triggers it from load instead of a command.
