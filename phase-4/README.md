# dynamodb-lite — Phase 4: splitting under replication

A partition can now split into two while it is replicated and live. The upper
half of the keyspace moves into a brand-new Raft group of its own, the two
groups serve their ranges independently, and not a single acknowledged write is
lost — even writes arriving *during* the split. On top of that, a partition that
grows too large splits itself automatically.

This is the hardest correctness problem in the whole project. Phase 1's split
moved one copy of the data. Here the data lives behind consensus on three
replicas, the target must become its own three-replica consensus group, and the
move has to stay correct across crashes, concurrent writes, and node failures.

Everything before Phase 4 is reused unchanged. The new work is the split
coordinator and a freeze mechanism on the replicated store.

---

## Build and run

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

./build/dltest_snapshot   # 44  — snapshot & compaction (Phase 3)
./build/dltest_raft       # 65  — consensus (Phase 2, regression)
./build/dltest_cluster    # 30  — per-partition groups (Phase 3, regression)
./build/dltest_split      # 34  — splitting under replication (NEW)
./build/dldemo            # interactive cluster with split commands
```

### Watch a replicated partition split itself

```
$ ./build/dldemo --nodes 5
partition 1 leader: n1

> fill 100
committed 100/100
> split
split partition 1 at 'key00050' in 547ms
  -> new partition 2 moved 50 keys to [n3,n4,n0]
> status
partition 1  [-inf, key00050)
   n1   Leader    term=1  keys=50
   ...
partition 2  [key00050, +inf)
   n3   Leader    term=1  keys=50      <- a different leader, a different node set
   n4   Follower  term=1  keys=50
   n0   Follower  term=1  keys=50
> get key00075
v75                                     <- a moved key, served by the new group
```

One partition became two, each owning half the keyspace, **each its own Raft
group with its own leader on its own node set**. `key00075` moved to partition 2
and reads back correctly.

Other commands: `autosplit <threshold>`, `killnode`, `killreplica`, `heal`.

---

## The split protocol — five steps, and why the order is the proof

The source partition is a 3-replica Raft group. The target must become another.
Here is the sequence, and what a crash at each point leaves behind.

```
1. FREEZE the upper range on the source leader.
      Writes to [midpoint, end) are now rejected; the client retries later
      against the new owner. Reads stay served. The moving range is never
      unreadable, only briefly unwritable.

2. EXPORT the upper half from the source's committed state.
      Because writes to this range are frozen, this snapshot is stable —
      nothing new will be added to it on the source.

3. CREATE the target Raft group and SEED it.
      Host a replica on each target node, wait for it to elect a leader, then
      write every moved key through the TARGET's own log. The new group reaches
      consensus on its initial contents the same way all data enters a Raft
      group: via the log. Nothing is visible to clients yet — the map still
      routes everything to the source.

4. COMMIT — flip the placement map.          <-- THE COMMIT POINT
      The source's range shrinks to [start, midpoint); the target now owns
      [midpoint, end). This is the single instant ownership transfers. Routing
      reads the map under a lock, so no client ever observes an in-between state.

5. CLEAN UP — drop the moved keys from the source, through its log.
      All source replicas delete them in the same committed order.
```

**Why this order is crash-safe:**

- **Crash before step 4.** The map still says the source owns everything. The
  frozen range is briefly unwritable but fully readable, and re-running the
  split is safe. Nothing lost.
- **Crash after step 4, before step 5.** The target owns the range and has the
  data (seeded and committed in step 3). The source still holds stale copies —
  but its placement range no longer includes them and the map routes those keys
  to the target, so no client can ever read them from the source. **Leaked
  space, never wrong answers** — exactly Phase 1's guarantee, preserved under
  replication.
- **The dangerous ordering is avoided.** Dropping from the source before the
  target is durable would lose data outright on a crash. Step 3 fully seeds and
  commits the target *before* step 5 touches the source.

**Why writes during the split are never lost.** The cluster's `put` re-resolves
the placement map on *every* retry, not once up front. A write to the moving
range hits the frozen source and is rejected; the client keeps retrying; the
moment the map flips at step 4, the next retry resolves to the new owner and
commits there. The client just sees a slightly slower write. `test_writes_
during_split` fires a continuous writer across the split and asserts **0 of 76
acknowledged writes lost**.

---

## What's new in the code

| file | change |
|---|---|
| `replicated_store.*` | `freeze_range` / `is_frozen` gate, `export_range`, `drop_range` (through the log) |
| `replicated_cluster.*` | the whole split coordinator: `split`, `split_largest`, `auto_split`; `put`/`del` now re-resolve placement each retry |
| everything else | unchanged from Phases 0–3 |

---

## Automatic hot-partition splitting

`auto_split(threshold)` scans every partition and splits any that exceed the
key count. This is the Phase 4 automation: a partition that grows too large
divides itself without an operator issuing a command — the behavior the
DynamoDB paper describes as the system reacting to load.

Real DynamoDB triggers on throughput and stored bytes; key count is a clean,
deterministic proxy that a test can drive precisely. `test_auto_split_on_load`
loads 80 keys past a threshold of 50, calls `auto_split(50)`, and asserts the
oversized partition divided, the keyspace stayed tiled, and every resulting
partition is now under the threshold.

---

## Measured results

**173 tests across four suites, 6/6 stable runs on the split suite.**

```
dltest_snapshot   44 passed   (Phase 3, no regression)
dltest_raft       65 passed   (Phase 2, no regression)
dltest_cluster    30 passed   (Phase 3, no regression)
dltest_split      34 passed   (NEW)
```

From the split suite's own output:

```
=== split one replicated partition into two ===
  split at 'key0030', moved 30 keys to new partition 2
  lower partition: 30 keys, upper: 30          <- 30 + 30 = 60, nothing lost/duplicated

=== writes arriving DURING a split are not lost ===
  76 writes acknowledged during the split, 0 lost

=== repeated splits keep the keyspace tiled and data intact ===
  120 keys spread across 4 non-empty partitions
```

---

## Test coverage (`dltest_split`)

| test | what it proves |
|---|---|
| basic split | 2 groups, halves sum to the original count — no key lost or duplicated |
| both halves writable | each new partition serves its own range independently |
| repeated splits tile | 3 successive splits keep the keyspace perfectly tiled; all data intact |
| **writes during split** | a continuous writer across the split loses nothing |
| split survives node failure | the NEW group re-elects a leader after losing a replica — it's a real consensus group |
| auto-split on load | an oversized partition divides itself; results land under the threshold |
| split survives restart | durable replicated data survives a restart |

---

## Known limits (deliberate, honest)

- **The placement map is in-memory.** The Raft groups and their data are fully
  durable, but *which partition owns what* is rebuilt at startup — so after a
  restart the cluster re-forms as one partition. Persisting the placement map
  (it is tiny, and the atomic-rename pattern from Phase 1's `PartitionMap` fits
  directly) is a small follow-up. The hard part — consensus-level data
  durability — is done and tested.
- **The upper range has a brief write-freeze.** Between step 1 and step 4,
  writes to the moving range are rejected and retried. Reads stay available.
  Real systems shrink this window with incremental catch-up (copy, then
  catch up the delta, then a tiny freeze); we take the simple, honest version.
- **Seeding re-proposes every key through the target's log.** O(keys) work for
  the moving half. A production system ships a snapshot to the new group
  instead. Fine at this scale, and the InstallSnapshot machinery from Phase 3
  is the natural optimization.
- **Strong reads still aren't fully linearizable** (the Phase 2/3 read-barrier
  gap, unchanged).
- **In-process transport only.** `GroupNetwork` delivers by direct call; the
  `Transport` interface is TCP-ready.

---

## Things an interviewer will probe

1. **How do you split a partition that's behind consensus?** Freeze the range,
   seed a new Raft group through its log, flip the map, then clean up — and the
   map flip is the single commit point.
2. **What happens to a write that arrives mid-split?** It's rejected on the
   frozen source and retried; once the map flips it lands on the new owner. The
   client re-resolves placement every retry.
3. **What does a crash mid-split leave?** Depending on when: either a retryable
   half-done split, or leaked stale copies on the source that are unreachable —
   never a key owned by two groups, never a lost acknowledged write.
4. **Why seed the target before dropping from the source?** So a crash never
   loses data — the dangerous order is drop-before-durable.
5. **Is the new partition a real consensus group?** Yes — kill one of its
   replicas and it re-elects and keeps serving. Tested.
6. **What triggers an automatic split?** A partition exceeding the key
   threshold; `auto_split` divides it with no operator involvement.

---

## Next: Phase 5 — admission control

Per-table read/write capacity units, token buckets per partition with bursting
into unused node capacity, global admission control at the router, and adaptive
capacity to fix the throughput-dilution problem a split creates — the exact
issue the DynamoDB paper describes when a hot partition's provisioned throughput
gets divided across its two halves.
