# Project 3 report

Vashisht Borkar (vb471) and Saransh Batwe (ssb209)

## Protocol

We chose Raft because leader election and log replication was good for key value store. Reference: https://raft.github.io/raft.pdf

## Invariants 

The leader saves a Put to its log and then sends to followers. Followers log changes before acknowledging. The leader advances the commit index once it has received majority. Each replica applies committed commands in order. The leader replies after applying the request. Reads also go through the log and retries use the same clerk ID and sequence number.

## Disk format

The replica stores its term, vote, log, and snapshot in state.gob. It syncs a temporary file, renames it over the previous file, and syncs the directory so a crash leaves a complete state file. The snapshots preserve the map and reply cache while trimming the applied log.

## Failure scenarios

If leader crashes mid operation, majority elects a new leader and the clerk retries with the same req ID. A leader by itself cannot commit fresh requests, and a rejoining follower catches up from the log or a snapshot. After restarting with the intact disks, the replicas will load their saved state and apply the log as the new leader establishes commitment.

## Performance

On cd.cs.rutgers.edu, the project benchmarks measured 15,638 SGD steps/sec for P2 and 136.6 for P3. P3 adds one peer round-trip to Get, and Put still needs one peer round-trip on the critical path. P2 uses zero fsyncs per operation, while P3 waits for durable replication to a majority, which usually costs four fsyncs on the critical path in a three-replica cluster, two on the leader and two on the acknowledging follower.

## Grading cases

The tests passed for concurrent appends, lost-reply retries across failover, two leader crashes in a five-peer cluster, minority partition healing, intact-disk restart, and snapshot catch-up. The 10000 operation test passed with and without the race detector, though the saved reply cache kept growing. The opt-in empty-disk test failed because a wiped replica can vote before catching up.


## AI use



