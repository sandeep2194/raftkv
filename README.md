# raftkv

A distributed, strongly consistent key-value store built on the Raft consensus algorithm, written from scratch in Go.
No Raft library is used: the consensus core, the write-ahead log, snapshots, membership changes and the client
protocol are all in this repository. The only dependency outside the standard library is
[porcupine](https://github.com/anishathalye/porcupine), and only in tests.

What makes it more than a toy is how it is tested: the same consensus code runs under a deterministic simulated
network that drops, delays, reorders and duplicates messages, partitions the cluster (including one-way partitions
and a partitioned leader), crashes and restarts nodes, skews their clocks, and changes the membership while clients
keep reading and writing. Every recorded history is checked for linearizability, and safety invariants are checked
after every single event. Results are in [Test results](#test-results).

This is a learning and portfolio project, not production software: see [Limitations](#limitations).

## Features

| | |
|---|---|
| Leader election | randomized timeouts, pre-vote, leader stickiness, check-quorum step-down |
| Log replication | per-follower progress, fast backtracking on conflict, bounded batches, commit only by counting replicas of the leader's own term |
| Persistence | CRC-framed write-ahead log, fsync before any message that depends on it, torn-tail recovery |
| Compaction | snapshots of the state machine, log truncation, `InstallSnapshot` for followers that fell behind |
| Reads | linearizable via **ReadIndex** (no clocks involved), always served by the leader |
| Writes | put, delete, compare-and-swap, applied exactly once even when clients retry |
| Membership | single-server add / remove, with the safety conditions the dissertation requires |
| API | HTTP: `GET/PUT/DELETE /kv/{key}`, CAS through `?expect=` / `?absent=`, `307` redirect to the leader |
| CLI | `raftkv serve`, `get`, `put`, `delete`, `cas`, `member add/remove`, `status` |
| Demo | three-node `docker compose` cluster |

## Quick start

Needs Docker. The nodes advertise `nodeN:808N` to each other, so use the CLI inside the compose network:

```sh
docker compose up -d --build
alias kv='docker compose exec node1 raftkv'

kv put -addr node1:8081 greeting hello
kv get -addr node2:8082 greeting          # a follower: the client follows the redirect to the leader
kv cas -addr node1:8081 greeting hello hi # compare-and-swap
kv status -addr node3:8083                # this node's term, role, leader, commit index, members

docker compose stop node1                 # kill a node (the leader, if it was)
kv put -addr node2:8082,node3:8083 after failover   # a new leader is elected within about a second
kv get -addr node2:8082,node3:8083 greeting
docker compose start node1                # it rejoins and catches up from the leader's log or snapshot
```

Without Docker: `go build ./cmd/raftkv`, then
`raftkv serve -id 1 -advertise 127.0.0.1:8081 -data ./d1 -peers 1=127.0.0.1:8081,2=127.0.0.1:8082,3=127.0.0.1:8083`
(and the same for 2 and 3). Plain HTTP works too: `curl -L -X PUT --data hello localhost:8081/kv/greeting`.

To grow the cluster, start a fourth process with no `-peers` (it waits to be added), then ask the cluster to add it:

```sh
raftkv serve -id 4 -advertise 127.0.0.1:8084 -data ./d4
raftkv member -addr 127.0.0.1:8081 add 4 127.0.0.1:8084      # and later: member remove 4
```

### HTTP API

| | |
|---|---|
| `GET /kv/{key}` | `200 {"found":true,"value":..}` or `404 {"found":false}`; linearizable |
| `PUT /kv/{key}` (body = value) | `200 {"ok":true}` |
| `PUT /kv/{key}?expect=OLD` / `?absent=true` | compare-and-swap: `200` if swapped, `409` with the current value if not |
| `DELETE /kv/{key}` | `200 {"existed":bool}` |
| `POST /members` `{"op":"add","id":4,"addr":"h:p"}` / `{"op":"remove","id":4}` | membership change, answered when committed |
| `GET /status` | this node's view: role, term, leader, commit and applied index, members |

A node that is not the leader answers `307` with the leader's address; with no leader it answers `503` and
`Retry-After`. A `503` with `"retry":true` means the outcome of a write is unknown (timeout, leadership change).
To make a retry safe, send `X-Raftkv-Client-Id` and `X-Raftkv-Seq` and repeat the **same** pair on every retry of one
request; the cluster then applies it once and returns the original result. The bundled client does this itself.

## Design

```
cmd/raftkv            CLI
internal/server       HTTP transport between nodes, client API, clock          (the only code with goroutines)
internal/client      Go client: redirects, retries, exactly-once request ids
internal/replica      applies committed entries to the state machine, answers waiting requests, compacts
internal/kv           the replicated map: put / delete / CAS, sessions, snapshot encoding
internal/raft         the consensus node: a pure state machine, no goroutines, timers or sockets
internal/storage      write-ahead log + snapshot files
internal/sim          deterministic simulator, fault injection, linearizability and invariant checks (test harness)
```

### The node is a function, not a thread

`raft.Node` owns no goroutine, timer or socket. A driver calls `Tick()` for each clock tick, `Step(msg)` for each
incoming message, `Propose` / `ReadIndex` for client requests, and then collects the consequences with `Ready()`:
messages to send, entries that became committed, reads that were confirmed. Everything the node needs to remember
is written to the `Storage` **before** the call returns, so any message in `Ready()` is already safe to send.

That one decision pays for most of the testing story: the production server and the simulator drive the *same*
code, and the simulator, being a single goroutine with a seeded random number generator and virtual time, is fully
deterministic. A failing seed replays exactly.

### Elections

* A follower that hears nothing for a randomized 1x to 2x of the election timeout runs a **pre-vote** round: it asks
  whether it *would* win at term+1, without raising anyone's term. Only if a majority says yes does it become a
  candidate. A partitioned node therefore never inflates its term and cannot depose a healthy leader when it
  returns.
* **Leader stickiness**: a server that heard from a leader within the minimum election timeout refuses to vote or
  pre-vote for anyone else. Together with pre-vote this also stops a server that was removed from the cluster (and
  never learned about it) from disrupting the rest.
* **Check-quorum**: a leader that has not heard from a majority for an election timeout steps down.
* Votes are granted per term at most once, only to a candidate whose log is at least as up to date
  (higher last term, or equal term and not shorter), and the vote is persisted before the reply is sent.

### Replication and commit

The leader keeps `match` and `next` per follower. It sends entries optimistically (advancing `next` immediately) and
rewinds on a rejection, which carries a hint of where the follower's log ends, so a diverged follower is repaired in
a round trip or two rather than one entry at a time. A follower accepts entries only if its log contains the entry
at `prevLogIndex` with the matching term; it truncates its own log only at a real conflict (a different term at
the same index), never because of a stale, duplicated or reordered message, and treats a request to overwrite a
committed entry as corruption and stops.

The commit index advances to the highest index stored on a majority **and** whose entry is from the leader's current
term (Raft paper section 5.4.2, the "Figure 8" rule). A new leader appends a no-op entry on election so that
entries from earlier terms get committed along with it.

### Persistence

`internal/storage` keeps a write-ahead log of CRC-32C-framed records (hard state, entry batches, a snapshot marker)
and fsyncs after every write. On open it replays the log and cuts off a torn final record, so a crash in the middle
of a write loses only a write that was never acknowledged. Compaction writes the new snapshot file, then a complete
replacement WAL (hard state, snapshot marker, remaining entries) and renames it over the old one; the rename is the
commit point, so a crash leaves either the old or the new state, never a mix. The directory is fsynced after each
rename.

### Snapshots and compaction

The replica takes a snapshot of the key-value state (including the client sessions, see below) every
`-snapshot-every` applied entries and drops the log up to it. A follower whose next needed entry was compacted away
is sent the snapshot instead (at most once per election timeout), restores its state machine from it, and replaces
its log. If the follower already holds the snapshot's last entry it just advances its commit index.

### Linearizable reads: ReadIndex, not leases

A read goes through the leader and costs one round of heartbeats but no log entry:

1. The leader records the current commit index (first making sure it has committed an entry of its own term, so
   that index is up to date).
2. It broadcasts an append round stamped with a fresh sequence number and waits for a majority to acknowledge a
   round at least that new: proof that it was still the leader *after* the read arrived.
3. Once its state machine has applied up to the recorded index, it answers from local state.

The alternative, a **leader lease**, skips the round trip by assuming that no other leader can be elected while the
lease lasts, which is a claim about clocks running at nearly the same speed. A paused process, a skewed or stepped
clock, or a VM migration breaks it silently and produces stale reads. ReadIndex needs no clock agreement at all, so
correctness never depends on timing: only latency and liveness do. The price is one heartbeat round per read, which is the right trade for a store whose point is being correct. The
simulator runs with clocks up to 5x apart to check exactly this.

If the leader loses leadership while a read is waiting, the read fails with an error and the client retries
elsewhere.

### Exactly-once writes

A client that times out does not know whether its write happened, and simply resending it can apply it twice (fatal
for compare-and-swap). Each client therefore tags writes with a `(client id, sequence number)`; the replicated state
machine remembers the last sequence number and result per client, returns the stored result to a retry, and ignores a
request older than the client's latest. The table is part of the snapshot, so it survives compaction and restarts.

### Membership changes

Changes are single-server (add one voter or remove one voter), as in section 4.1 of the Raft dissertation: the old
and the new majority of any single-server change always overlap, so no two leaders can be elected for the same
term by disjoint majorities. A configuration entry takes effect on a server as soon as it is **appended**, not
committed. The leader refuses a change unless (a) it has committed an entry of its own term (otherwise two
overlapping uncommitted changes from different leaders are possible, the known bug in the original single-server
proposal), (b) the previous change is committed, and (c) exactly one voter differs. A leader that removes itself keeps
leading, without counting its own vote, until the entry commits, then steps down. A new server starts empty and
passive (it will not campaign until it appears in a configuration it holds), and is caught up by ordinary
replication or a snapshot. When a removed server's progress is dropped, the leader sends it one last append so that
it learns it is out.

## The safety argument

The properties Raft guarantees, where each is enforced, and how this repository checks it.

| Property | Enforced by | Checked by |
|---|---|---|
| **Election safety**: at most one leader per term | one persisted vote per term; leader needs a majority of the configuration in effect | simulator: after every event, no two nodes lead the same term |
| **Leader append-only** | the leader only appends; only followers truncate | by construction, and indirectly through the next property |
| **Log matching**: same index and term means identical prefix | follower checks `prevLogIndex`/`prevLogTerm` before appending | simulator: committed entries compared across nodes (next row) |
| **Leader completeness**: a committed entry is in every later leader's log | vote only for up-to-date logs; commit only entries of the current term counted on a majority | simulator: any divergence at a committed index is reported |
| **State machine safety**: no two nodes apply different entries at an index | all of the above | simulator: after every event, every node's committed entries are compared with every other's, index by index |
| **Linearizability** of the client-visible store | ReadIndex for reads, commit-then-apply for writes, exactly-once sessions | porcupine over every recorded history |
| **Durability**: acknowledged data survives crashes | fsync before sending anything that depends on it | crash/restart faults; torn-write unit tests |

An argument in prose for the part that is easiest to get wrong: suppose an entry is committed in term T, i.e.
stored on a majority M. Any later leader L of a term above T won votes from a majority V; M and V intersect in some
server S that stored the entry before voting for L, and S only votes for L if L's log is at least as up to date as
S's, which (by induction over terms) means L's log contains the entry. The commit rule matters because "stored on a
majority" does *not* imply "committed" for an entry from an older term: it can still be overwritten by a leader
that never saw it. The leader therefore counts only entries from its own term and gets older ones committed
indirectly. Removing that one condition is one of the bugs planted below (see what found it).

For membership changes the same intersection argument is applied to *consecutive* configurations: a majority of
C(old) and a majority of C(new) (which differ by one server) always share a server, so a leader elected under one
configuration cannot miss entries committed under the other.

## How the failure tests work

`internal/sim` simulates a whole cluster on one goroutine with virtual time (milliseconds) and one seeded
generator. Nothing in it reads the wall clock, spawns a goroutine or touches the real network, so a run is a pure
function of its configuration: the same seed gives byte-identical histories (`TestDeterministic` asserts it), and
any failure is replayed by running that seed alone.

* **Network.** Every message is scheduled for delivery after a random delay (which reorders messages), may be lost
  or delivered twice, and is dropped if the link is cut at send or at delivery time.
* **Nemesis** (a random fault every 0.15-1.2 s): random bipartitions; isolating the current leader; one-way link
  cuts (a node that can hear but not be heard, and the reverse); crashing a random node or the leader and
  restarting it later from its persisted state (everything volatile is lost, the disk survives); and, when enabled,
  adding a fresh server or removing a member.
* **Clocks.** Each node has its own tick speed, in one scenario up to 5x apart.
* **Clients.** Several concurrent clients issue gets, puts, deletes and compare-and-swaps on a handful of keys so
  that operations overlap and conflict. Each client behaves like the real one: a timeout or an error retries the
  *same* request (same client id and sequence number) against another node, following leader hints, and a request it
  gives up on is recorded as a write that may or may not have happened (it "never returns", so the checker may
  linearize it anywhere after its start, or never).
* **Invariants, after every event:** election safety (one leader per term) and state-machine safety (identical
  committed entry at each index on every node).
* **Linearizability.** The whole history, with real call and return times, goes to porcupine against a sequential
  model of the store (a register per key with put, delete, get, CAS; each key checked independently).
* **Liveness.** After the faults stop and the network heals, the cluster must elect a leader, complete a final write
  and read, and all voters must hold byte-identical state.
* **The checker has teeth.** `TestCheckerDetectsStaleReads` serves reads from a follower's local state, a classic
  bug, and requires porcupine to reject some seed. Below, the same is done for bugs planted in the consensus code.

Run it:

```sh
go test -race ./...                              # everything, a few seeds per scenario
RAFTKV_SEEDS=300 go test -run TestLinearizable -v ./internal/sim   # the soak: 300 seeds per scenario
```

## Test results

All numbers are from real runs on shared 2-CPU test runners (race detector on for `go test ./...`; the soak runs
`RAFTKV_SEEDS=300`). Seeds are 1..300 per scenario; every run is a different interleaving of faults.

### Soak: 2,100 randomized runs, no violations

| Scenario | Cluster | Faults | Ops completed | Indeterminate writes | Elections | Msgs lost / sent | Snapshots installed |
|---|---|---|---:|---:|---:|---:|---:|
| healthy | 3 | none | 205,515 | 0 | 300 | 0 / 3.0M | 0 |
| message faults | 5 | 15% loss, 10% duplication, delays to 80 ms, reordering | 230,066 | 63 | 301 | 911k / 7.9M | 0 |
| partitions | 5 | random, leader-isolating and one-way partitions; 3% loss, 3% dup | 316,176 | 33 | 3,221 | 972k / 8.3M | 7,433 |
| crashes | 3 | crash and restart nodes and leaders; 3% loss | 173,040 | 1 | 3,875 | 58k / 2.8M | 2,627 |
| clock skew | 3 | partitions + crashes, node clocks up to 5x apart | 187,525 | 816 | 2,835 | 259k / 1.9M | 2,452 |
| chaos | 5 | partitions + crashes + 5% loss, 5% dup, delays to 60 ms | 151,722 | 262 | 3,191 | 641k / 5.8M | 6,556 |
| membership | 3 to 5 | chaos plus adding and removing servers | 218,140 | 683 | 3,011 | 430k / 4.5M | 3,788 |
| **total** | | | **1,482,184** | 1,858 | **16,734** | | **22,856** |

Across all runs: every history was linearizable (zero checker timeouts), no safety invariant was ever violated
(not one run had two leaders in a term or two different committed entries at an index), and every run converged
after healing: a leader, a successful final write and read, identical state on every voter. Terms went as high as
28 in a 20-second run. "Indeterminate" writes are ones a client gave up on after 25 attempts; the checker treats
them as possibly applied.

### The checker and the invariants catch real bugs

A clean result means little unless the harness can fail. So I planted one bug at a time in the consensus code
(or the state machine) and ran the same 300-seed soak. Every one is caught, three of them only by a targeted test:

| Planted bug | Caught by | Where |
|---|---|---|
| Followers' local reads served without confirming leadership (the classic stale read) | linearizability checker | within 30 seeds (`TestCheckerDetectsStaleReads`) |
| Voting for candidates whose log is behind | state-machine-safety invariant: "committed a different entry at index 86" | seed 1 |
| Follower skips the `prevLogTerm` consistency check | state-machine-safety invariant | seed 1 |
| Follower truncates and rewrites entries it already has (what a reordered or duplicated append would do) | the node's own committed-entry guard, reported by the simulator | seed 1 |
| No client de-duplication (a retried write applies twice) | linearizability checker | seed 1 in 5 of 7 scenarios |
| ReadIndex serves without a majority acknowledging, **and** check-quorum disabled | linearizability checker | seed 1 |
| ReadIndex serves without a majority acknowledging, check-quorum left on | linearizability checker, **only** in the clock-skew scenario | seed 153 |
| Leader commits an entry of an older term by counting replicas (Raft paper, Figure 8) | **not found by 2,100 random runs**; scripted test `TestOldTermEntryIsNotCommittedByCounting` | deterministic |
| A granted vote is not persisted before replying | **not found by 2,100 random runs**; scripted test `TestVoteSurvivesRestart` | deterministic |

Two things in that table are worth saying plainly. First, the random search did *not* find the Figure 8 bug or the
unpersisted vote: both need a very specific interleaving (a crash between a vote and a second candidate's request in
the same term; a leader that dies holding an old-term entry on a majority before it appends anything of its own),
so each has a deterministic test that scripts the exact scenario and fails when the bug is planted. Random
simulation is good at the broad class of bugs and poor at the needle-in-a-haystack ones, which is why both kinds
of test exist. Second, the clock-skew row: with leader leases or an unconfirmed read, the old leader's "I am still
leader" window is stretched when its clock runs slow; only the skewed scenario shows the stale read when check-quorum
is on. The correct ReadIndex implementation passes the same scenario, because it never looks at a clock.

### Other tests

* Unit tests of the node (election, stickiness, ReadIndex needs a quorum and fails on step-down, membership rules,
  restart recovery, snapshot catch-up), the state machine (CAS, exactly-once, snapshot round trip) and the storage
  layer (reopen, torn tail, bit flip, compaction, installed snapshot, gap detection).
* Integration tests start three real servers on local ports with real files: reads and writes, CAS, follower
  redirects, leader killed and restarted, whole-cluster restart, and a server added then removed (all under the race
  detector).
* `TestDeterministic`: the same seed twice gives the identical trace; a different seed gives a different one.


## Limitations

Honest list of what this is not.

* **Not production hardened.** No TLS or authentication, JSON over HTTP between nodes, and no flow
  control or pipelining beyond bounded append batches.
* **Reads are leader-only** and cost a full heartbeat round each (no batching of concurrent reads
  into one round); there are no follower reads.
* **Snapshots travel as one message** and are held in memory in full; there is no chunking or streaming. The WAL is
  rewritten in full at each compaction (cost proportional to the entries kept, which is small after compaction).
* **Client sessions never expire**, so the de-duplication table grows with the number of distinct client ids.
* **Membership.** No non-voting learner phase: a freshly added, empty server counts toward the quorum immediately,
  so availability dips until it catches up (add servers one at a time to a healthy cluster). No automatic removal of
  dead servers, and a server that was down when it was removed learns of it only from a later message.
* **No leadership transfer**, no joint consensus (arbitrary multi-server changes are rejected, not supported).
* **Disk model.** Storage assumes `fsync` is honest and that a crash only tears the last write. A bit flip in the
  middle of the log is treated like a torn tail (the log is cut there), which a real system would rather treat as
  corruption and re-replicate from a peer. The simulator's crash model keeps the disk intact; torn writes are covered
  by storage unit tests, not by the simulation.
* **What the simulator does not cover.** Message corruption, Byzantine behavior, disk-full and I/O errors, and real
  scheduling races (the production server's one mutex and goroutines are exercised by integration tests with the
  race detector, not by the simulation). It does not prove the implementation correct: it searches a large space of
  failure interleavings and found nothing; the planted-bug table shows how good that search is.
* A Jepsen-style result is only as strong as its model and its histories: the model here is a per-key register, so
  it does not check cross-key properties (there are no multi-key transactions to check).

## Development

```sh
gofmt -l .  &&  go vet ./...  &&  go test -race ./...
golangci-lint run ./...        # v2, config in .golangci.yml
```

`scripts/demo-test.sh` runs the compose demo end to end (leader killed, failover, rejoin).

CI (GitHub Actions) runs formatting, vet, the race-detector test run, lint, and a 300-seed soak of the simulator.

## References

* Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014).
* Diego Ongaro, *Consensus: Bridging Theory and Practice* (PhD dissertation, 2014): pre-vote (section 9.6), leader
  stickiness (4.2.3), ReadIndex and leases (6.4), single-server membership changes (4.1), and the safety bug in
  them (see the raft-dev mailing list, 2015).
* Kyle Kingsbury, [Jepsen](https://jepsen.io); Anish Athalye, [porcupine](https://github.com/anishathalye/porcupine),
  an implementation of the Wing-Gong / Lowe linearizability checking algorithm.
