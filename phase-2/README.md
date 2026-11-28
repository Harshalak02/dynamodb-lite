# dynamodb-lite — Phase 2: replication and consensus

Each partition is now a Raft group. Writes go to a leader, replicate to a
majority, and only then return. Kill the leader and a new one takes over
holding every acknowledged write. Split the network and the minority side
refuses to commit rather than diverging.

Phase 0's storage engine is still here unchanged. Phase 1's partitioning drops
on top of this in Phase 3 — this phase builds consensus for a single group
first, because debugging Raft and partition routing simultaneously is a bad idea.

---

## Build and run

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

./build/dltest    # 65 tests
./build/dldemo    # 5-node cluster you can break by hand
```

### Break it yourself

```
$ ./build/dldemo --nodes 5
leader elected: n0 (term 1)

> put alpha 1
committed by n0 in 41ms

> kill n0
n0 isolated. watch 'status' for a new election.

> status
node  role        term   log     commit   keys    reachable
n0    Leader      1      3       3        1       NO
n1    Leader      2      4       4        1       yes
n2    Follower    2      4       4        1       yes
...

> put beta 2
committed by n1 in 38ms
```

Note `n0` still calling itself Leader while unreachable. That is correct and is
the heart of split-brain safety: a partitioned leader may *believe* it leads,
but it cannot *commit* anything, because it cannot reach a majority. Claiming
leadership is harmless. Committing without a quorum is not.

Try the real partition:

```
> partition n0,n1 n2,n3,n4
partitioned 2 vs 3. only the side with a majority can commit.
> put gamma 3
NOT COMMITTED (no quorum, or leadership lost)
> heal
```

Other commands: `getfrom <node> <key>` (read one replica directly),
`droprate 0.3`, `revive <node>`.

---

## Architecture

```
   client
     │  put("k","v")
     ▼
┌──────────────────────────────────────────────────────────┐
│ LEADER                                                    │
│  1. append to raft.log        (durable)                   │
│  2. send AppendEntries to all followers ──────┐           │
│  3. wait for MAJORITY to ack  ◄───────────────┤           │
│  4. mark committed                            │           │
│  5. apply to Store (Phase 0 WAL + table)      │           │
│  6. return to client                          │           │
└───────────────────────────────────────────────┼───────────┘
                                                │
              ┌─────────────────────────────────┴──────┐
              ▼                                        ▼
      ┌───────────────┐                        ┌───────────────┐
      │ FOLLOWER      │                        │ FOLLOWER      │
      │ append to log │                        │ append to log │
      │ ack           │                        │ ack           │
      │ apply on      │                        │ apply on      │
      │ commit signal │                        │ commit signal │
      └───────────────┘                        └───────────────┘
```

There are now **two logs**, doing different jobs. Worth being precise about:

| | `raft.log` | `wal.log` (inside each Store) |
|---|---|---|
| holds | ordered commands agreed by a majority | this replica's local durability record |
| answers | *what happened, in what order, cluster-wide* | *what does this one machine have* |
| new in | Phase 2 | Phase 0 |

A command is committed by Raft, then applied to the Store, which writes it to
its own WAL and updates its table. Every replica applies the identical sequence
in the identical order, so every replica reaches the identical state. That is
state machine replication, and it's why the standard design is *replicate the
log, not the state* — logs are ordered and comparable; arbitrary state is not.

| file | responsibility |
|---|---|
| `raft_types.h` | log entries, the two RPC message types, roles |
| `raft_log.h/.cpp` | persistent log + `currentTerm`/`votedFor` |
| `transport.h` | how nodes reach each other (abstract) |
| `network.h/.cpp` | in-process transport with fault injection |
| `raft.h/.cpp` | the algorithm: elections, replication, commit |
| `replicated_store.h/.cpp` | Raft group + Phase 0 Store |

---

## Why a majority — the whole trick in one paragraph

An entry is committed once a **majority** holds it. Any two majorities of the
same set must share at least one member. So a committed entry sits on at least
one node in every possible majority. A candidate needs a majority of votes, and
voters refuse candidates whose logs are behind theirs. Therefore any new
leader's voting majority contains a node holding every committed entry — and
that node would have refused to vote for a candidate missing them.

**A leader cannot be elected without every committed entry.** That's Leader
Completeness, and it falls straight out of set overlap.

The same overlap kills split brain. Partition 3 nodes 1-vs-2: the lone node
can't reach 2 votes and can't commit. The pair can. Two independent majorities
cannot exist, so two leaders cannot both commit.

It's also why clusters are odd-sized. 4 nodes tolerate exactly as many failures
as 3 (one), while costing more machines and more round trips.

---

## Design decisions worth defending

### Why randomize the election timeout?

It's not a tuning detail — it's what breaks symmetry. If every node timed out at
the same instant they'd all become candidates together, split the vote, and
repeat forever. Random timeouts in `[min, max]` mean one node almost always
wakes first and wins before the others start.

The heartbeat interval must sit an order of magnitude below the minimum election
timeout. Too narrow a gap and ordinary scheduling jitter makes a healthy
follower time out and call a pointless election — which I hit for real while
building this (see bug 3 below).

### Why does a heartbeat use the same RPC as replication?

Raft needs exactly two RPCs. A heartbeat is just `AppendEntries` carrying no
entries, which means every heartbeat also performs the consistency check and
carries the commit index for free. Fewer message types, fewer edge cases.

### Why wait for commit instead of acking on append?

An entry in the leader's log alone is not safe. If the leader dies before
replicating it, a new leader elected from the survivors won't have it and it
disappears. Acking early would be acking a write that can vanish — the same
lost-acknowledged-write bug Phase 0 exists to prevent, one layer up.

### Why does `propose()` wait for *applied*, not *committed*?

Committed means a majority has it and it can never be lost. Applied means this
node has actually run it against the state machine. Returning at commit would
let `put("k","v")` succeed and an immediately following `get("k")` return
nothing. Clients reasonably expect to read their own writes.

### Why is overwriting a follower's log not data loss?

If a deposed leader accepted entries that never reached a majority, those
entries were never committed and were never acknowledged to any client. The new
leader's log is authoritative and the follower discards its divergent suffix.
`test_split_brain_resolves` watches exactly this happen — and asserts that an
entry committed *before* the partition survives it all.

### Why an in-process network for the tests?

Because the interesting Raft failures are about **timing**, and timing over real
sockets isn't reproducible. "Cut the leader off from both followers at the exact
moment it has replicated to one but not the other" is describable and arrangeable
here, and essentially impossible to arrange reliably with `iptables` and `sleep`.

Same approach MIT's 6.5840 labs use, for the same reason. The `Transport`
interface exists so a TCP implementation drops in without Raft noticing — that's
the next increment.

---

## Three real bugs hit while building this

Worth reading; these are the parts that show the work was actually done.

### 1. Dangling transport pointer

`Network::add()` replaced the transport object each node already held a raw
pointer to. The old one was destroyed, the node kept using it, and the first
election segfaulted. Fixed by not recreating a transport that already exists.

A plain C++ lifetime bug, not a distributed-systems one — but it's exactly what
you hit when wiring objects together and it cost real debugging time.

### 2. Missing no-op entry on election (the genuinely subtle one)

A newly elected leader holds every committed entry, but does not **know** which
are committed. The commit rule (§5.4.2) forbids counting replicas for entries
from *previous* terms — they only commit indirectly, once a current-term entry
commits above them.

So writes acknowledged by the old leader read as **absent** on the new leader
until fresh traffic arrives. My `test_leader_failure_reelection` caught it as a
Leader Completeness failure.

The fix is one line: the new leader immediately appends a no-op entry in its own
term. Committing that drags every earlier entry over the line. Standard practice
(§8 of the paper), and its absence is one of the most common real-world Raft bugs.

### 3. `last_applied_` advanced before the apply ran

The apply loop set `last_applied_ = next` *before* calling the state machine.
Since `propose()` waits on `last_applied_`, a waiting thread could observe the
entry as applied and return success while the write was still in flight —
client reads its own write, gets nothing.

Fixed by advancing only after the apply returns, plus an `applying_` guard so
two threads can't interleave draining the queue (both replicator threads and
`handle_append_entries` can reach it).

This one was **intermittent** — roughly 1 run in 8. Consensus bugs are usually
like that, which is why the test suite gets run repeatedly rather than once.

---

## Measured results

**65 tests, 27 consecutive clean runs, 0 failures.**

Selected output:

```
=== leader dies, a new one takes over ===
  killed leader n2 (term 1)
  new leader n0 (term 2)

=== network partition cannot produce two committing leaders ===
  partitioned 2 (with the old leader) vs 3
  majority leader n2 term 2 is making progress

=== all replicas converge to identical logs ===
  all replicas converged on 25 keys       (after 30% message loss)

=== no acknowledged write is ever lost, across repeated leader kills ===
  20 attempted, 20 acknowledged, 0 lost
```

---

## Test coverage

| test | what it proves |
|---|---|
| `test_persistence_across_restart` | `currentTerm`, `votedFor`, and the log survive a restart |
| `test_log_conflict_resolution` | a divergent tail is overwritten and the correction persists |
| `test_single_node_cluster` | one vote is a majority of one |
| `test_election_basic` | **Election Safety** — never two leaders at once |
| `test_no_leader_without_majority` | an isolated node campaigns forever and never wins |
| `test_replication` | **State Machine Safety** — every replica identical; followers refuse strong reads |
| `test_follower_failure` | 2 of 3 is still a quorum; the returning replica self-heals |
| `test_leader_failure_reelection` | **Leader Completeness** — new leader holds every committed entry |
| `test_split_brain_prevented` | minority-side leader cannot commit; majority side progresses |
| `test_split_brain_resolves` | healing discards the uncommitted tail, keeps the committed one |
| `test_log_matching_after_churn` | **Log Matching** — all 5 converge after 30% message loss |
| `test_no_lost_acknowledged_writes` | **Durability** — nothing acknowledged is lost across repeated kills |
| `test_concurrent_writes` | 4 threads, all committed, all replicas identical |

---

## Known limits (deliberate)

- **Strong reads aren't fully linearizable.** Leadership is checked, but a
  partitioned leader can believe it still leads for up to one election timeout.
  Real Raft adds a read barrier — confirm leadership with a heartbeat round
  before answering. Noted in the code rather than papered over.
- **In-process transport only.** The `Transport` interface exists so TCP drops
  in cleanly; that's the next increment.
- **No log compaction / snapshotting.** The Raft log grows forever and lives
  entirely in memory. Phase 3. (Same problem Phase 0's compaction solved, one
  layer up — and the Raft paper treats snapshotting as exactly that.)
- **No membership changes.** The cluster is fixed at startup. Adding or removing
  a node safely is its own protocol (joint consensus, §6).
- **One Raft group.** Phase 3 gives every partition its own group, so the
  cluster runs hundreds in parallel.
- **No batching or pipelining.** Each entry gets its own round trip, which caps
  throughput well below what a real system achieves.

---

## Things an interviewer will probe

1. **Why a majority?** Any two majorities overlap, so a committed entry is in
   every possible future majority, and voters reject candidates missing it.
2. **What happens if the network splits 2-vs-3?** The minority can't commit. The
   majority elects and continues. Liveness is sacrificed, never correctness.
3. **Can two leaders exist at once?** Two can *claim* leadership briefly; only
   one can *commit*. Distinguishing those is the whole answer.
4. **Why can't a leader commit an entry from a previous term by counting
   replicas?** §5.4.2 — a replicated-but-uncommitted old entry could be counted
   as committed, then overwritten by a different leader that never had it.
5. **What's the no-op for?** So a new leader can commit prior-term entries and
   apply them. Ask me how I found this — the answer is a failing test.
6. **Why randomize election timeouts?** To break symmetry and avoid endless
   split votes.
7. **Does `put()` return on commit or on apply?** Apply — otherwise clients
   can't read their own writes.
8. **Why 3 or 5 nodes and not 4?** 4 tolerates the same single failure as 3 at
   higher cost.

---

## Next: Phase 3 — per-partition Raft groups

Merge Phase 1 and Phase 2: every partition becomes its own Raft group, so a
cluster runs many consensus groups in parallel. The interesting question is why
that's better than one big Raft group for the whole table — the answer is
parallelism: one hot partition's consensus traffic must not bottleneck every
other key range.

Then log compaction and snapshotting, so the Raft log stops growing forever.
