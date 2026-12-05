# P3 design notes

- Raft elects a leader. The leader replicates each operation, including reads, and commits it through a majority. Servers apply committed entries in order.
- The clerk retries with the same clerk ID and sequence number. Servers cache the original reply so a repeated append returns the same prior value.
- Each server saves its term, vote, log, and snapshot. Snapshots include the key-value map and cached replies. Compaction trims the applied log, and a follower that falls behind the retained log receives a snapshot.
- Restart with intact storage is supported. A wiped replica has no guard that keeps it from voting before catch-up.
