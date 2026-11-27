## Week 1 Notes

The main workflow for this project: write a test that only passes once the intended functionality exists, then implement it and run the test until it passes.

**RPC (Remote Procedure Call)** - A function that runs on another node. It can fail in ways a normal function call can't, and we emulate those failure modes in our simulated network: random delays, a chance for messages to get dropped, and partitioning nodes so they can't reach each other.

**Endpoint** - Besides the normal Network object, we've implemented Endpoint, a wrapper around the network that remembers the ID of the node it belongs to, so that ID doesn't have to be passed into the call function every time.

**Seeded rng** - It's hard to re-simulate a network failure to see what went wrong, so seeding the rng for message drops and delays lets us reproduce a failure for sequential calls. Once parallelism is involved, CPU scheduling isn't guaranteed to be the same each time, so we lose that guarantee there.

**Gob deep copy** - We simulate a network on one machine using goroutines as nodes, all inside the same process, so their data is directly accessible to each other. This is fine for immutable values like ints and strings, but for anything that's a pointer under the hood (slices, maps, pointers themselves), passing it only copies the reference, so multiple nodes could end up modifying the same underlying data. That couldn't happen on a real network, since data is sent over the wire and each side only ever has its own copy. So we deep-copy args and replies (encode with gob, decode into a fresh value) to make sure each RPC gets its own independent copy, and no node can reach into another's data.

## Week 2 Notes

**Term** - Each node keeps a number, its current term, which acts as a logical clock. A node adopts the highest term it sees in any RPC, and it increments its own term when it starts an election. The purpose of terms is to filter out old data and to make it easy to tell when a node is behind.

**Randomized election timeouts** - Election timeouts are random so that, once a leader dies, the nodes don't all become candidates at the same moment. If they did, each would vote for itself, no one would reach a majority, and the election would repeat indefinitely. With random timeouts, one node usually times out first and collects votes before the others become candidates.

**Heartbeats** - The leader regularly sends empty AppendEntries RPCs to its followers at a fixed interval. They announce that the leader is still alive and still running its term. If a node doesn't receive one within its election timeout, it assumes the leader has failed and switches from follower to candidate.

**Never hold the lock during an RPC** - If a node holds its lock while waiting for an RPC reply, it can't do anything else until the reply arrives. It can't answer RPCs from other nodes, serve `GetState`, or check its election deadline in the ticker. That makes the node look dead to its peers, which can trigger needless elections, and it can lead to deadlock.

**Stale replies** - A reply can arrive late because of network delays, possibly after the election it belongs to has already ended. Such a reply is obsolete, so we drop it instead of counting it.

## Week 3 Notes

**Voting restriction** - A node only votes for a candidate whose log is at least as up to date as its own. This protects committed entries. An entry is committed once a majority holds it, and a candidate needs a majority of votes to win, so the two groups always share at least one node. That node refuses any candidate missing the entry, so every winner holds every committed entry. Without the rule, a candidate missing a committed entry could win, and its followers would delete that entry while resolving conflicts, even though the client was already told it succeeded.

**Up to date** - Compare the last entries' terms first, and compare log lengths only if the terms are equal. A longer log with an older last term loses.

**Leader appends before replicating** - The leader's log is the only source for what it replicates, so `Submit` appends locally first. This is safe because `Submit` promises nothing until the entry is committed. If the leader crashes first, the entry may vanish, and that's allowed because no client was told it succeeded.

**Confirmed prefix** - A successful AppendEntries confirms only that the follower's log matches the leader's up to `PrevLogIndex + len(Entries)`. The leader sets `matchIndex` from that value, not from `LastIndex()`, because `Submit` can add entries while the RPC is in flight. The follower sets `commitIndex = min(LeaderCommit, PrevLogIndex + len(Entries))`, because it hasn't verified anything beyond that against this leader.

**Truncate only on a real conflict** - A follower deletes entries only when an existing entry has a different term than the leader's entry at that index. A delayed, duplicated or heartbeat RPC knows less than the follower's log, and truncating on it could delete entries the leader already counted toward a majority. Entries that match are skipped, not treated as the end of the message.

**Commit counts only current-term entries** - A leader never commits an entry from an older term just by counting replicas (Figure 8). This ensures the code upholds its promise of a committed entry will never be lost because otherwise, the entry that was committed could be erased by a new leader that doesn't hold it. Once a current-term entry on top of it reaches a majority, the up-to-date voting rule forces every future leader to hold that entry, and therefore everything before it, including the old entry, so the old entry can no longer be overwritten and is committed indirectly.

**Applier** - Committed entries are collected under the lock, then sent on the apply channel after unlocking, so a slow consumer can't freeze the node. Exactly one applier goroutine runs per node, which keeps order and delivers each entry once. Known gap: a blocked send can't be cancelled after `Kill()`, so week 4 adds a `done` channel with `select`.

**Bugs I hit** - Truncating on every AppendEntries wiped the log on a heartbeat. Using `break` instead of `continue` in the entries loop skipped entries after a matching one. An `if / else if` treated heartbeat successes as failures. `nextIndex` started at zeros instead of `lastIndex + 1`. `Submit` ran without the lock. The election timer reset even when a vote was denied. The up-to-date check compared `currentTerm` instead of the last log terms. Each now has a test that guards it.

**Churn tests** - `TestChurn5` (seed 1) converged with 152 entries applied out of 970 submitted. The ratio is low because most submissions hit non-leaders or isolated nodes and are dropped.

## Week 4 Notes

**Storage interface** - Raft persists its state through a small `Save`/`Load` interface that it defines itself, not a concrete type. The real store can be in-memory for tests or file-backed for real nodes, and Raft never knows which one it's talking to, so the implementation can be swapped without touching the consensus code. The actual serialization lives in the log layer, so when snapshots add an index offset in week 6, only the log's encode/decode has to change.

**persist / readPersist** - A node must keep its important data (the current term, its last vote, and its log) so that if it fails, it can restart and keep running the consensus algorithm without breaking it. If a node forgot who it voted for, it could cast a second vote in the same term, and two leaders could be elected with no single majority behind either. The node saves this state before replying to any RPC that changed it, not just before updating it: the durable write has to happen before the node tells anyone else about the change. Everything else (commitIndex, state, matchIndex, the timers) is volatile and rebuilt after a restart by re-replication, so it is not persisted.

**Fast conflict backup** - When an AppendEntries is rejected on the consistency check, the old code backed `nextIndex` up one entry per round trip, which is slow for a follower that is far behind. Instead the follower now reports where the conflict is. If its log is too short to even reach `PrevLogIndex`, it returns `ConflictTerm = -1` and `ConflictIndex = lastIndex + 1`. If it has an entry there but the term differs, it returns that term and the first index of that term's run. The leader then jumps back a whole term in one step: if it has the conflicting term, to just past its own last entry of that term; otherwise to `ConflictIndex`. A backup is only applied if it moves `nextIndex` backward, so a duplicated or stale reply can never push it forward.

**Commit safety for old-term entries (Figure 8)** - A leader can't commit an entry from an earlier term just because a majority stores it. The majority that holds it isn't fixed: a node missing that entry can still win a later election, because the up-to-date rule compares the last log entry and that node may hold a higher-term entry at the same index. Once it wins it overwrites the old entry everywhere, and if the leader had already called it committed, that promise is broken. The fix is to only commit by replica count when the entry is from the current term. Once a current-term entry is replicated to a majority, every future election majority overlaps that set, so at least one voter holds the entry and refuses any candidate missing it. Every future leader therefore holds the current-term entry, and so holds everything before it, including the old entry. The old entry can no longer be overwritten, so it commits indirectly once the current-term entry on top of it commits.

**Bugs I hit** - A restarted node reused the same `nodes[i]` slot that its old drain goroutine was still reading, a data race the detector caught; the fix was to have each drain goroutine capture its own node instead of re-reading the shared slice. Adding the conflict fields also broke the duplicate-reply test, which had been sending a failure reply with no conflict info, a reply a real follower can no longer produce.

**Churn test** - The week's "done when": commands are submitted while one node at a time is crashed and restarted, and no committed index may ever hold two different commands across nodes. It converges with every node applying the same final command.

## Week 5 Notes

**The KV service sits on top of Raft** - Raft replicates opaque commands and knows nothing about keys and values. The KV server wraps a Raft node: a request becomes an `Op`, goes in through `Submit`, and is only acted on once it comes back out the apply channel as committed. A single apply goroutine drains the channel, so every replica applies the same ops in the same order. The state machine is just a `map[string]string`.

**Waiting for your own command** - A request submits its `Op`, gets the log index Raft assigned it, and blocks until that index is applied. The apply goroutine and the request are different goroutines, joined by a per-index channel (buffered size 1, so the applier can always send and move on even if the waiter left). The lock is never held while sending or receiving on it.

**An index is not an identity** - If a leader submits at index `i` but loses leadership before `i` commits, a different command can land there instead. So the apply result carries the applied command's `(ClientID, Seq)`, and the waiter compares it against what it submitted; on a mismatch it returns "not leader" and the client retries. The wait also has a timeout, so a command that never commits doesn't block the request forever.

**Commit, then crash before replying** - The case the client design is built around. A leader commits `Put(x, 1)` to a majority, then crashes before replying. A timeout tells the client nothing: it can't tell "committed, reply lost" from "never committed," so it must retry. But a retry is a fresh log entry, and Raft will commit it too, so the command could apply twice. Raft gives at-least-once; the client wants exactly-once, and dedup closes the gap.

**Dedup: ClientID + Seq** - Each client has a stable `ClientID` and a `Seq` that increments once per operation and is reused across retries, so an op and all its retries share one stamp. The state machine keeps the highest `Seq` applied per client and skips any op not greater than it. One number per client is enough because a client sends one op at a time, so its sequence numbers arrive in order. Sequence numbers start at 1, so a stored 0 means "nothing seen yet." The table lives in the state machine and is updated on the apply path, so it stays identical on every node (and week 6 snapshots will have to include it).

**The client finds the leader by trying** - It holds no knowledge of who the leader is: it bumps `Seq` once, then tries servers in turn, reusing that `Seq` on every attempt, and remembers whichever one accepts as a hint. `Seq` is bumped once per operation, outside the retry loop, not once per attempt; otherwise a retried command would look new to the dedup table and apply twice.

**Bugs I hit** - A `Put` reused a hardcoded `Seq` of 1, so the second `Put` from the same server looked like a duplicate and was dropped; the caller has to supply `ClientID`/`Seq`. With sequences starting at 0 the `Seq <= lastSeen` check skipped the first op, which is why they start at 1. `Server.Kill` did a bare `close` and panicked on a double kill; a `sync.Once` fixed it.

**Tests** - Apply and dedup in isolation (the dedup test was confirmed to fail, reporting the doubled value, before the guard was added), a put-then-get through a three-node cluster (a lone node doesn't self-elect), a clerk that survives the leader being killed mid-stream, concurrent clients on independent keys, concurrent clients whose per-key write counts must come out exactly right, and durability across a leader kill and restart. Full linearizability checking with recorded histories is week 7.