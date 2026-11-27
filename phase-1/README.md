# dynamodb-lite — Phase 1: partitioning and routing

One partition became many. The keyspace is now split into contiguous ranges
spread across nodes, with a metadata service that tracks ownership and a router
that caches it.

Phase 0's storage engine is here **completely unchanged** — same WAL, same
checksums, same crash recovery. That was the point of building it properly
first: partitioning is a layer on top, not a rewrite.

Still no replication and no networking. Those arrive together in Phase 2,
because Raft needs the network anyway.

---

## Build and run

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

./build/dltest    # 81 tests
./build/dlcli     # interactive cluster shell
```

### See it work in thirty seconds

```
$ ./build/dlcli --nodes 4
> fill 1000
inserted 1000 keys
> partitions
id    node      keys    range
1     node0     1000    [-inf, +inf)

> split
split partition 1 at 'key00500'
  new partition 2 on node1, moved 500 keys
> split
> split
> partitions
id    node      keys    range
1     node0     250     [-inf, key00250)
3     node2     250     [key00250, key00500)
2     node1     250     [key00500, key00750)
4     node3     250     [key00750, +inf)

> verify
OK: keyspace is perfectly tiled across 4 partition(s)
```

One partition holding everything became four partitions of exactly 250 keys
each, one per node, with no gaps or overlaps in the keyspace.

Useful commands: `route <key>` (where would this go, without touching it),
`nodes`, `routerstats`, `scan`, `verify`.

---

## Architecture

```
                        client
                          |
                          v
                   +-------------+        cache miss / redirect
                   |   Router    | - - - - - - - - - - - - - +
                   |  (caches    |                           |
                   |   the map)  |                           v
                   +------+------+                  +------------------+
                          |                         | PartitionMap     |
        route key -> partition -> node              | (metadata svc)   |
                          |                         | key -> partition |
          +---------------+---------------+         |      -> node     |
          v               v               v         +------------------+
      +-------+       +-------+       +-------+
      | node0 |       | node1 |       | node2 |
      +-------+       +-------+       +-------+
       p1  p4          p2              p3  p5     <- partitions, each with
       |   |           |               |   |         its own WAL + Store
      [Store]         [Store]         [Store]        (all Phase 0 code)
```

Four new concepts, each in its own file:

| component | file | responsibility |
|---|---|---|
| `KeyRange` | `keyrange.h` | a half-open interval `[start, end)` |
| `PartitionMap` | `partition_map.h/.cpp` | the metadata service — who owns what |
| `Partition` | `partition.h/.cpp` | a Store plus the range it's responsible for |
| `Node` | `node.h/.cpp` | a server hosting many partitions |
| `Router` | `router.h/.cpp` | client-facing routing with a local map cache |
| `Cluster` | `cluster.h/.cpp` | control plane — performs splits |

---

## Why each design decision

### Why half-open ranges `[start, end)`?

Because partitions must tile the keyspace with no gaps and no overlaps.

```
P1 = ["",  "dog")     P2 = ["dog", "")
```

`"dog"` belongs to P2 and nowhere else. With closed ranges every boundary key
would belong to two partitions, and both would accept writes for it and silently
diverge. That's a correctness bug, not a style preference.

`verify()` asserts the tiling after every operation, and the tests call it after
every split.

### Why does a cluster start as ONE partition?

Every DynamoDB table begins life as a single partition owning the entire
keyspace, and splits only as data and traffic demand it. You don't pre-shard
into 64 pieces and hope you guessed the key distribution correctly.

This matters because the right number of partitions depends on data you don't
have yet. Splitting on demand adapts; guessing up front doesn't.

### Why split at the MEDIAN key, not the midpoint of the range?

Splitting `["a", "z")` at `"m"` sounds fair. But if every key starts with
`"user:"`, you get one empty partition and one unchanged one — the split
"succeeds" while accomplishing nothing, and a hot-partition splitter retrying
would loop forever.

The median of the keys actually stored guarantees a real 50/50 division. The
demo above shows it: 1000 keys → four partitions of exactly 250.

### Why does each partition get its own WAL?

Partitions must be movable and splittable one at a time. A single shared log per
node would mean moving one partition requires untangling its records from
everyone else's.

It also kills Phase 0's single-mutex bottleneck for free: two partitions on the
same node take different locks, so writes to different key ranges now proceed in
parallel.

### Why does the router cache the partition map?

Without a cache, every request costs a second round trip:

```
client -> router -> METADATA -> router -> storage -> back
```

That puts the cluster's entire request volume on one service. When it falls over,
nothing routes and everything is down. The transcript describes exactly this
failure mode and the two layers of defence DynamoDB built against it.

With a cache:

```
client -> router (hit) -> storage -> back
```

**Measured here: 2000 requests, 0 metadata lookups.** Real DynamoDB reports a
99.75% hit rate.

### Why is a stale cache safe?

A cache that can be wrong sounds alarming for a database. It's fine because the
cache is never the authority. Three things protect us:

1. `Partition::put/get/del` reject keys outside their range → `WrongPartition`
2. `Node::find` returns `nullptr` for partitions it doesn't host
3. On either signal, the router refreshes and retries — transparently

The storage layer is the authority on what it owns. The cache is a hint that's
usually right and *always checked*. A misrouted request gets bounced, not
silently misapplied. That's the difference between a slow request and silent
data loss.

Same pattern as a TLB, an ARP cache, or a DNS resolver: cache aggressively,
verify at the destination, invalidate on mismatch.

You can watch it happen — `test_stale_cache_redirect` splits a partition behind
the router's back, then reads a moved key and asserts `redirects > 0` and that
the read still returned the right answer.

### Why exactly two attempts on a redirect, not a loop?

A correct refresh always produces a map at least as new as the one that failed,
so one retry suffices under normal operation. An unbounded loop would turn a
persistent bug — say a partition with no valid home — into a hang instead of a
clean error.

---

## The split protocol

This is the most important code in Phase 1. Ordering is everything.

```
1. pick the midpoint         median of keys actually stored
2. copy upper half           to the destination partition, made durable
3. UPDATE THE MAP            <- COMMIT POINT
4. shrink the source's range  so it starts rejecting keys it no longer owns
5. drop the moved rows        from the source
```

**Step 3 is the commit point.** Before it, the original partition is still the
authority and every read and write is served correctly by it. After it, the new
partition is. There is no window where both or neither is true.

**Crash between 3 and 5?** The source keeps stale copies of moved keys. They're
unreachable — both the map and the source's own range check send those keys
elsewhere — so no client can ever read them. They just waste disk until a
background sweep removes them. Leaked space, never wrong answers.

**The dangerous ordering** would be deleting from the source before the
destination's copy is durable. A crash there loses data outright. Copy first,
commit, then clean up.

`test_split_moves_data` asserts the thing that actually matters: total key count
is unchanged. Nothing lost, nothing duplicated.

---

## Measured results

All 81 tests pass.

**Splits divide data evenly:**
```
1000 keys, 1 partition  ->  3 splits  ->  250 / 250 / 250 / 250 across 4 nodes
```

**Cache eliminates metadata load:**
```
2000 requests: 2000 hits, 0 misses (100% hit rate), 0 metadata lookups
```

**Stale cache self-corrects:**
```
redirects=1 refreshes=1  (stale request bounced, retried, succeeded)
no key became unreachable
```

**Invariants hold under stress:** 6 consecutive splits with `verify()` and a
key-count check after each; 8 concurrent client threads against a 4-partition
cluster; full restart with 300 keys across 5 partitions.

---

## Test coverage

`./build/dltest` — 81 assertions across 12 tests:

| test | what it proves |
|---|---|
| `test_keyrange` | half-open semantics; boundary keys belong to exactly one side |
| `test_partition_map_lookup` | O(log n) predecessor routing; split key goes to the RIGHT partition |
| `test_partition_map_persistence` | map and node assignments survive restart |
| `test_routing_basic` | put/get/del/scan through the router |
| `test_split_moves_data` | **key count unchanged** — nothing lost or duplicated |
| `test_repeated_splits` | tiling invariant holds across 6 splits; data spreads over nodes |
| `test_stale_cache_redirect` | stale cache produces a redirect, not a wrong answer |
| `test_wrong_partition_rejected` | a partition refuses keys outside its range |
| `test_scan_across_partitions` | multi-partition scan is globally sorted, bounds respected |
| `test_restart_preserves_everything` | 300 keys across 5 partitions survive restart |
| `test_concurrent_routing` | 8 threads, no lost writes, tiling intact |
| `test_cache_hit_rate` | warm router places **zero** load on metadata |

---

## Known limits (deliberate, fixed in later phases)

- **No replication.** One copy of each partition. A node dies, its data is gone.
  This is the entire subject of Phase 2.
- **No networking.** Nodes are objects in one process. The interfaces are shaped
  like network services (look up by id, act, return a status) so Phase 2 changes
  the transport and little else.
- **Splits are manual.** `split` on the CLI, `split_largest()` in code. Automatic
  hot-partition detection is Phase 4.
- **Splits are blocking.** The partition is unavailable for writes during the
  copy. Real systems do this incrementally with a catch-up phase.
- **Splits leave tombstones.** Step 5 deletes rows from the source, which appends
  a tombstone per row. A partition that was split can hold 3x more log records
  than live keys until compaction runs — visible in the test output as
  `recovered 225 records, 75 live keys`. Phase 0's compaction handles it; the
  split just doesn't trigger it eagerly.
- **Load balancing is by key count.** Real balancing keys off request rate, CPU,
  and disk. That's Phase 5.
- **Range partitioning only.** See below.

### Range vs hash partitioning

We partition on raw keys, so partitions own contiguous ranges. Real DynamoDB
hashes the partition key first and partitions the *hash space*. The tradeoff:

| | range (what we built) | hash (what DynamoDB does) |
|---|---|---|
| range scans | cheap, contiguous | impossible without touching every partition |
| sequential keys | **all traffic hits one partition** | spread evenly |
| split behaviour | must split repeatedly to chase a hotspot | uniform by construction |

Range partitioning has a genuine pathology: partition by timestamp and every
write goes to the newest partition while the rest sit idle. The transcript
describes this exact problem and DynamoDB's answer to it — adaptive capacity —
which is Phase 5.

Swapping in hash partitioning means changing what the router hashes before
looking up, and nothing else. The `KeyRange` machinery works identically over a
hash space.

---

## Things an interviewer will probe

1. **Why does a table start as one partition instead of pre-sharding?** The right
   partition count depends on data you don't have yet.
2. **What happens if the router's cache is stale?** The destination rejects the
   request, the router refreshes and retries. The cache is a hint, never the
   authority.
3. **Walk me through a split.** Copy, commit the map, shrink the source, clean up
   — and explain why a crash at each step is safe.
4. **Why split at the median rather than the range midpoint?** Key distributions
   aren't uniform; the midpoint can produce an empty half.
5. **What's expensive now that wasn't before?** Range scans. One local operation
   became a scatter-gather that gets slower as the cluster grows. That's why
   DynamoDB pushes you toward single-partition queries.
6. **Range or hash partitioning — which and why?** Both, with the tradeoff above.
7. **What breaks if a node dies right now?** Its partitions are unreachable and
   their data is gone. Phase 2.

---

## Next: Phase 2 — replication and consensus

Each partition becomes a Raft group of three replicas across separate processes.
The leader takes writes and strongly-consistent reads; followers serve
eventually-consistent reads. Kill the leader, watch a new one get elected, and
prove no acknowledged write was lost.

The `seq` field in the Phase 0 record format has been waiting for this since
day one.
