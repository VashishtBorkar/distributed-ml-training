# Project 3 report notes

Vashisht Borkar (vb471). Confirm any partner name and NetID before submitting.

## Protocol and write path

We chose Raft because its leader election and replicated log fit the key-value store. Reference: Diego Ongaro and John Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf), 2014.

The leader saves a Put to its log before sending it to followers. Followers save log changes before acknowledging. The leader advances the commit index once a majority has replicated an entry from its current term. Each replica applies committed commands in order. The leader replies after applying the request. Reads also go through the log, and retries use the same clerk ID and sequence number.

## Disk and recovery

The server writes a temporary state file, syncs it, renames it over the previous file, and syncs the directory. Every 256 applied entries, it saves a snapshot of the map and reply cache with the remaining log. After restart, the snapshot restores the applied state and Raft replays the suffix as it establishes commitment.

- Leader crash: the remaining majority elects a new leader. A retried append uses the original request ID and can recover its cached reply.
- Minority partition: the isolated leader cannot complete a fresh read or write. The majority can continue, and replicas reconcile their logs when the partition heals.
- Offline follower: it catches up through the log or receives a snapshot if the entries it needs were compacted.
- Full restart with intact disks: peers restore saved state and elect a leader. A committed entry in the new leader's term lets it apply the preceding log prefix.

## What passed and what is missing

- Race-enabled tests passed for leader failover, a lost append reply, minority partition and healing, two leader failures in a five-peer cluster, full restart with intact disks, and snapshot catch-up. Eight concurrent clients made 1,000 appends with no missing or duplicate updates in the test.
- The 10,000-operation test passed without the race detector. The retained log stayed within the tested compaction window, and the leader's sampled state file peaked at 122,475 bytes. The reply cache still retains one result per distinct request. The race-enabled storage run timed out before completion.
- Empty-disk voting protection is missing. The opt-in test reproduced a wiped peer granting a vote before catch-up.

## Performance

The recorded P3 run reached 128.6 SGD steps/sec. The P2 report records an average of 3,029 steps/sec. Confirm the final numbers on the same iLab machine before reporting a comparison. P2 reads were local to the primary and writes waited for the backup. P3 orders both reads and writes through Raft and waits for durable replication to a majority. Each Raft append still rewrites and syncs saved state under the server lock, which adds disk wait. The optional server commit counter is absent, so the harness reports zero for that metric.
