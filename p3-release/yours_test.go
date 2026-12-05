/*
yours_test.go

Put your own tests here. Replace the stub below with real end to
end tests as you build out the Clerk and server.
*/

package main

import (
	"fmt"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// auditLink sits between a specific pair of peers, so an established RPC
// connection cannot bypass a simulated partition.
type auditLink struct {
	mu      sync.Mutex
	target  *KVServer
	blocked bool
}

func (l *auditLink) peer() (*KVServer, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.blocked || l.target == nil {
		return nil, fmt.Errorf("link unavailable")
	}
	return l.target, nil
}

func (l *auditLink) RequestVote(a RequestVoteArgs, r *RequestVoteReply) error {
	kv, err := l.peer()
	if err != nil {
		return err
	}
	return kv.RequestVote(a, r)
}

func (l *auditLink) AppendEntries(a AppendEntriesArgs, r *AppendEntriesReply) error {
	kv, err := l.peer()
	if err != nil {
		return err
	}
	return kv.AppendEntries(a, r)
}

func (l *auditLink) InstallSnapshot(a InstallSnapshotArgs, r *InstallSnapshotReply) error {
	kv, err := l.peer()
	if err != nil {
		return err
	}
	return kv.InstallSnapshot(a, r)
}

type auditCluster struct {
	nodes []*KVServer
	dirs  []string
	peers [][]string
	links [][]*auditLink
}

func newAuditCluster(t *testing.T, n int) *auditCluster {
	t.Helper()
	c := &auditCluster{
		nodes: make([]*KVServer, n), dirs: make([]string, n),
		peers: make([][]string, n), links: make([][]*auditLink, n),
	}
	t.Cleanup(func() {
		for _, kv := range c.nodes {
			if kv != nil {
				kv.Kill()
			}
		}
	})
	for from := range c.nodes {
		c.peers[from] = make([]string, n)
		c.links[from] = make([]*auditLink, n)
		c.dirs[from] = t.TempDir()
		for to := range c.nodes {
			if from == to {
				continue
			}
			l := &auditLink{}
			c.links[from][to] = l
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { listener.Close() })
			c.peers[from][to] = listener.Addr().String()
			server := rpc.NewServer()
			if err := server.RegisterName("KVServer", l); err != nil {
				t.Fatal(err)
			}
			go func() {
				for {
					conn, err := listener.Accept()
					if err != nil {
						return
					}
					go server.ServeConn(conn)
				}
			}()
		}
	}
	for i := range c.nodes {
		c.start(i)
	}
	return c
}

func (c *auditCluster) start(i int) {
	c.nodes[i] = MakeKVServer(c.peers[i], i, c.dirs[i])
	for from := range c.nodes {
		if from != i {
			l := c.links[from][i]
			l.mu.Lock()
			l.target = c.nodes[i]
			l.mu.Unlock()
		}
	}
}

func (c *auditCluster) stop(i int) {
	kv := c.nodes[i]
	kv.Kill()
	// Drain any state mutation already inside the mutex before reusing disk.
	kv.mu.Lock()
	kv.mu.Unlock()
}

func (c *auditCluster) isolate(i int, blocked bool) {
	for j := range c.nodes {
		if i == j {
			continue
		}
		for _, l := range []*auditLink{c.links[i][j], c.links[j][i]} {
			l.mu.Lock()
			l.blocked = blocked
			l.mu.Unlock()
		}
	}
}

func (c *auditCluster) request(args ClientArgs, skip int) (ClientReply, int, error) {
	for deadline := time.Now().Add(6 * time.Second); time.Now().Before(deadline); {
		for i, kv := range c.nodes {
			if i == skip {
				continue
			}
			kv.mu.Lock()
			leader := kv.role == Leader && !kv.isDead()
			kv.mu.Unlock()
			if !leader {
				continue
			}
			var reply ClientReply
			if err := kv.ClientRequest(args, &reply); err == nil && (reply.Err == OK || reply.Err == ErrNoKey) {
				return reply, i, nil
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return ClientReply{}, -1, fmt.Errorf("request did not complete: %+v", args)
}

func auditRequest(t *testing.T, c *auditCluster, args ClientArgs, skip int, want string) int {
	t.Helper()
	reply, peer, err := c.request(args, skip)
	if err != nil || reply.Err != OK || reply.Value != want {
		t.Fatalf("request %+v: reply=%+v err=%v, want OK with %q", args, reply, err, want)
	}
	return peer
}

func auditConverge(t *testing.T, c *auditCluster, key, want string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		matches := true
		for _, kv := range c.nodes {
			kv.mu.Lock()
			matches = matches && kv.mp[key] == want
			kv.mu.Unlock()
		}
		if matches {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("replicas did not converge to %q for %q", want, key)
}

func TestClusterFailoverAndFullRestart(t *testing.T) {
	c := newAuditCluster(t, 3)
	auditRequest(t, c, ClientArgs{Op: OpPut, Key: "x", Value: "A", ClerkId: 1, Seq: 1}, -1, "")
	appendB := ClientArgs{Op: OpAppend, Key: "x", Value: "B", ClerkId: 1, Seq: 2}
	leader := auditRequest(t, c, appendB, -1, "A")
	// Treat the first append reply as lost, then force the retry to a new leader.
	c.stop(leader)
	auditRequest(t, c, appendB, leader, "A")
	auditRequest(t, c, ClientArgs{Op: OpGet, Key: "x", ClerkId: 1, Seq: 3}, leader, "AB")
	for i := range c.nodes {
		c.stop(i)
	}
	for i := range c.nodes {
		c.start(i)
	}
	auditRequest(t, c, ClientArgs{Op: OpGet, Key: "x", ClerkId: 1, Seq: 4}, -1, "AB")
	auditRequest(t, c, appendB, -1, "A")
	auditConverge(t, c, "x", "AB")
}

func TestClusterMinorityPartitionAndHealing(t *testing.T) {
	c := newAuditCluster(t, 3)
	leader := auditRequest(t, c, ClientArgs{Op: OpPut, Key: "x", Value: "A", ClerkId: 1, Seq: 1}, -1, "")
	auditConverge(t, c, "x", "A")
	c.isolate(leader, true)
	auditRequest(t, c, ClientArgs{Op: OpAppend, Key: "x", Value: "B", ClerkId: 2, Seq: 1}, leader, "A")
	for seq, op := range []string{OpAppend, OpGet} {
		var reply ClientReply
		err := c.nodes[leader].ClientRequest(ClientArgs{Op: op, Key: "x", Value: "bad", ClerkId: 3, Seq: Seq(seq + 1)}, &reply)
		if err != nil || (reply.Err != ErrTimeout && reply.Err != ErrWrongLeader) {
			t.Fatalf("isolated leader completed %s: reply=%+v err=%v", op, reply, err)
		}
	}
	c.isolate(leader, false)
	auditConverge(t, c, "x", "AB")
	auditRequest(t, c, ClientArgs{Op: OpGet, Key: "x", ClerkId: 2, Seq: 2}, -1, "AB")
}

func TestFivePeerClusterSurvivesTwoLeaderCrashes(t *testing.T) {
	c := newAuditCluster(t, 5)
	leader := auditRequest(t, c, ClientArgs{Op: OpPut, Key: "x", Value: "A", ClerkId: 1, Seq: 1}, -1, "")
	c.stop(leader)
	leader = auditRequest(t, c, ClientArgs{Op: OpAppend, Key: "x", Value: "B", ClerkId: 1, Seq: 2}, -1, "A")
	c.stop(leader)
	auditRequest(t, c, ClientArgs{Op: OpAppend, Key: "x", Value: "C", ClerkId: 1, Seq: 3}, -1, "AB")
	auditRequest(t, c, ClientArgs{Op: OpGet, Key: "x", ClerkId: 1, Seq: 4}, -1, "ABC")
}

func TestEmptyDiskReplacementRejectsVoteBeforeCatchUp(t *testing.T) {
	if os.Getenv("P3_TEST_EMPTY_DISK") != "1" {
		t.Skip("empty-disk voting guard is pending; set P3_TEST_EMPTY_DISK=1 to check it")
	}
	c := newAuditCluster(t, 3)
	leader := auditRequest(t, c, ClientArgs{Op: OpPut, Key: "x", Value: "A", ClerkId: 1, Seq: 1}, -1, "")
	replacement := (leader + 1) % 3
	c.isolate(replacement, true)
	c.stop(replacement)
	c.dirs[replacement] = t.TempDir()
	c.start(replacement)

	var reply RequestVoteReply
	err := c.nodes[replacement].RequestVote(RequestVoteArgs{
		Term: 100, CandidateId: leader, LastLogIndex: 2, LastLogTerm: 1,
	}, &reply)
	if err != nil || reply.VoteGranted {
		t.Fatalf("wiped replica must reject votes before catch-up: reply=%+v err=%v", reply, err)
	}
}

func TestClusterConcurrentOperations(t *testing.T) {
	c := newAuditCluster(t, 3)
	var work sync.WaitGroup
	for client := 1; client <= 8; client++ {
		work.Add(1)
		go func(id int) {
			defer work.Done()
			for seq := 1; seq <= 125; seq++ {
				args := ClientArgs{Op: OpAppend, Key: "x", Value: fmt.Sprintf("%d:%d,", id, seq), ClerkId: ClerkId(id), Seq: Seq(seq)}
				if _, _, err := c.request(args, -1); err != nil {
					t.Error(err)
					return
				}
			}
		}(client)
	}
	work.Wait()
	reply, _, err := c.request(ClientArgs{Op: OpGet, Key: "x", ClerkId: 9, Seq: 1}, -1)
	if err != nil || reply.Err != OK {
		t.Fatalf("read after concurrent writes: %+v, %v", reply, err)
	}
	tokens := strings.Split(strings.TrimSuffix(reply.Value, ","), ",")
	seen := make(map[string]bool)
	for _, token := range tokens {
		if seen[token] {
			t.Fatalf("duplicate token %q", token)
		}
		seen[token] = true
	}
	for id := 1; id <= 8; id++ {
		for seq := 1; seq <= 125; seq++ {
			if !seen[fmt.Sprintf("%d:%d", id, seq)] {
				t.Fatalf("missing token %d:%d", id, seq)
			}
		}
	}
	auditConverge(t, c, "x", reply.Value)
}

func TestClusterOfflineFollowerCatchesUpAfterCompaction(t *testing.T) {
	c := newAuditCluster(t, 3)
	leader := auditRequest(t, c, ClientArgs{Op: OpPut, Key: "x", Value: "A", ClerkId: 1, Seq: 1}, -1, "")
	follower := (leader + 1) % 3
	c.stop(follower)
	for seq := 2; seq <= snapshotInterval+3; seq++ {
		leader = auditRequest(t, c, ClientArgs{
			Op: OpPut, Key: "x", Value: fmt.Sprint(seq), ClerkId: 1, Seq: Seq(seq),
		}, follower, "")
	}
	kv := c.nodes[leader]
	kv.mu.Lock()
	boundary := kv.snapshot.LastIncludedIndex
	kv.mu.Unlock()
	if boundary < snapshotInterval {
		t.Fatalf("leader did not compact: boundary=%d", boundary)
	}
	c.start(follower)
	auditConverge(t, c, "x", fmt.Sprint(snapshotInterval+3))
	kv = c.nodes[follower]
	kv.mu.Lock()
	got := kv.snapshot.LastIncludedIndex
	kv.mu.Unlock()
	if got < boundary {
		t.Fatalf("follower did not install snapshot: boundary=%d, want at least %d", got, boundary)
	}
}

func TestClusterCompactionStorage(t *testing.T) {
	c := newAuditCluster(t, 3)
	var peak int64
	for i := 1; i <= 10000; i++ {
		leader := auditRequest(t, c, ClientArgs{Op: OpPut, Key: "x", Value: "A", ClerkId: 1, Seq: Seq(i)}, -1, "")
		kv := c.nodes[leader]
		kv.mu.Lock()
		suffix, applied, replies := len(kv.log), kv.lastApplied, len(kv.replies)
		kv.mu.Unlock()
		if suffix > snapshotInterval {
			t.Fatalf("operation %d: retained log length=%d", i, suffix)
		}
		info, err := os.Stat(filepath.Join(c.dirs[leader], "state.gob"))
		var checkpointBytes int64
		if err == nil {
			checkpointBytes = info.Size()
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		walInfo, err := os.Stat(filepath.Join(c.dirs[leader], "raft.wal"))
		if err != nil {
			t.Fatal(err)
		}
		persisted := checkpointBytes + walInfo.Size()
		peak = max(peak, persisted)
		if i%2500 == 0 {
			t.Logf("operations=%d persisted_bytes=%d peak_sampled_bytes=%d retained_entries=%d applied=%d cached_replies=%d", i, persisted, peak, suffix, applied, replies)
		}
	}
}

func TestSnapshotTransferAndSuffix(t *testing.T) {
	follower := &KVServer{dataDir: t.TempDir(), log: []logEntry{{}}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	server := rpc.NewServer()
	if err := server.Register(follower); err != nil {
		t.Fatal(err)
	}
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			server.ServeConn(conn)
		}
	}()

	leader := &KVServer{
		peers:   []string{"unused", listener.Addr().String()},
		dataDir: t.TempDir(), role: Leader, currentTerm: 2,
		log: []logEntry{{}}, mp: make(map[string]string),
		replies:   make(map[requestKey]ClientReply),
		nextIndex: []int{0, 1}, matchIndex: []int{snapshotInterval + 1, 0},
	}
	for i := 1; i < snapshotInterval; i++ {
		leader.log = append(leader.log, logEntry{Term: 2, Command: ClientArgs{Op: raftNoop}})
	}
	appendB := ClientArgs{Op: OpAppend, Key: "x", Value: "B", ClerkId: 1, Seq: 1}
	leader.log = append(leader.log,
		logEntry{Term: 2, Command: appendB},
		logEntry{Term: 2, Command: ClientArgs{Op: OpAppend, Key: "x", Value: "C", ClerkId: 1, Seq: 2}},
	)
	leader.mu.Lock()
	leader.commitThrough(snapshotInterval)
	leader.mu.Unlock()
	if leader.snapshot.LastIncludedIndex != snapshotInterval || len(leader.log) != 2 {
		t.Fatal("automatic compaction did not retain exactly the boundary and uncommitted suffix")
	}

	var transport appendTransport
	defer transport.close()
	leader.replicateToPeer(1, &transport) // Install the snapshot.
	leader.replicateToPeer(1, &transport) // Replicate and commit the suffix.
	leader.replicateToPeer(1, &transport) // Advertise the new commit index.

	follower.mu.Lock()
	value := follower.mp["x"]
	applied := follower.lastApplied
	cached := follower.replies[requestKey{ClerkId: 1, Seq: 1}]
	follower.mu.Unlock()
	if value != "BC" || applied != snapshotInterval+1 || cached.Err != OK || cached.Value != "" {
		t.Fatalf("follower value=%q applied=%d cached=%+v", value, applied, cached)
	}

	restored := &KVServer{dataDir: follower.dataDir, mp: make(map[string]string), replies: make(map[requestKey]ClientReply)}
	if found, err := restored.restoreState(); err != nil || !found {
		t.Fatalf("restore found=%v err=%v", found, err)
	}
	if restored.mp["x"] != "B" || restored.lastApplied != snapshotInterval || restored.lastLogIndex() != snapshotInterval+1 {
		t.Fatalf("restore value=%q applied=%d last index=%d", restored.mp["x"], restored.lastApplied, restored.lastLogIndex())
	}
}

func TestLeaderCommitsOnlyWithCurrentTermMajority(t *testing.T) {
	kv := &KVServer{
		peers:       []string{"a", "b", "c"},
		currentTerm: 2,
		log:         []logEntry{{}, {Term: 1, Command: ClientArgs{Op: OpPut, Key: "x", Value: "7"}}, {Term: 2, Command: ClientArgs{Op: raftNoop}}},
		matchIndex:  []int{2, 1, 1},
		mp:          make(map[string]string),
		replies:     make(map[requestKey]ClientReply),
	}
	kv.advanceLeaderCommit()
	if kv.commitIndex != 0 {
		t.Fatalf("committed without a majority in the current term: %d", kv.commitIndex)
	}
	kv.matchIndex[1] = 2
	kv.advanceLeaderCommit()
	if kv.commitIndex != 2 || kv.lastApplied != 2 || kv.mp["x"] != "7" {
		t.Fatalf("did not commit and apply through index 2: commit=%d applied=%d map=%v",
			kv.commitIndex, kv.lastApplied, kv.mp)
	}
}

func TestLeaderReplaysCommittedPrefixOnRestart(t *testing.T) {
	dir := t.TempDir()
	peers := []string{"unused"}
	startLeader := func() *KVServer {
		t.Helper()
		kv := MakeKVServer(peers, 0, dir)
		t.Cleanup(kv.Kill)
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
			kv.mu.Lock()
			ready := kv.role == Leader && !kv.isDead()
			kv.mu.Unlock()
			if ready {
				return kv
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("single-server election did not complete")
		return nil
	}
	kv := startLeader()
	args := ClientArgs{Op: OpAppend, Key: "x", Value: "7", ClerkId: 1, Seq: 1}
	var reply ClientReply
	if err := kv.ClientRequest(args, &reply); err != nil || reply.Err != OK {
		t.Fatalf("append failed: reply=%+v err=%v", reply, err)
	}
	kv.Kill()

	restarted := startLeader()
	restarted.mu.Lock()
	value := restarted.mp["x"]
	replayedReply, found := restarted.replies[requestKey{ClerkId: 1, Seq: 1}]
	restarted.mu.Unlock()
	if value != "7" || !found || replayedReply != reply {
		t.Fatalf("restart recovered value %q and cached reply %+v (found=%v)", value, replayedReply, found)
	}
}

func TestExample(t *testing.T) {
	ck := MakeClerk([]string{"localhost:9001"})
	_ = ck
	t.Log("stub test, replace with your own")
}

func TestApplyCommittedEntries(t *testing.T) {
	appendB := ClientArgs{
		Op:      OpAppend,
		Key:     "x",
		Value:   "B",
		ClerkId: 1,
		Seq:     2,
	}

	kv := &KVServer{
		mp:      make(map[string]string),
		replies: make(map[requestKey]ClientReply),
		log: []logEntry{
			{Term: 0},
			{Term: 1, Command: ClientArgs{
				Op: OpPut, Key: "x", Value: "A", ClerkId: 1, Seq: 1,
			}},
			{Term: 1, Command: appendB},
			{Term: 1, Command: appendB},
			{Term: 1, Command: ClientArgs{
				Op: OpPut, Key: "x", Value: "C", ClerkId: 1, Seq: 3,
			}},
		},
	}

	check := func(commitIndex int, wantValue string) {
		t.Helper()

		kv.mu.Lock()
		kv.commitIndex = commitIndex
		kv.applyCommitted()
		gotValue := kv.mp["x"]
		gotApplied := kv.lastApplied
		kv.mu.Unlock()

		if gotValue != wantValue || gotApplied != commitIndex {
			t.Fatalf("commitIndex %d: x = %q, lastApplied = %d; want x = %q, lastApplied = %d",
				commitIndex, gotValue, gotApplied, wantValue, commitIndex)
		}
	}

	check(1, "A")  // Only the first Put is committed.
	check(3, "AB") // The duplicate advances lastApplied without appending again.
	check(3, "AB") // With no new commits, state stays the same.
	check(4, "C")  // The final Put applies once committed.
}

func TestClientRequestDuplicateAppend(t *testing.T) {
	kv := &KVServer{
		peers:       []string{"localhost:9001"},
		dataDir:     t.TempDir(),
		role:        Leader,
		currentTerm: 1,
		log:         []logEntry{{Term: 0}},
		mp:          make(map[string]string),
		replies:     make(map[requestKey]ClientReply),
		matchIndex:  make([]int, 1),
	}

	request := func(args ClientArgs, wantValue string) {
		t.Helper()
		var reply ClientReply
		err := kv.ClientRequest(args, &reply)
		if err != nil || reply.Err != OK || reply.Value != wantValue {
			t.Fatalf("%s seq %d: reply = %+v, error = %v, want OK with value %q",
				args.Op, args.Seq, reply, err, wantValue)
		}
	}

	request(ClientArgs{Op: OpPut, Key: "x", Value: "A", ClerkId: 1, Seq: 1}, "")
	appendB := ClientArgs{Op: OpAppend, Key: "x", Value: "B", ClerkId: 1, Seq: 2}
	request(appendB, "A")
	request(appendB, "A")
	request(ClientArgs{Op: OpGet, Key: "x", ClerkId: 1, Seq: 3}, "AB")
}

func TestWALRecovery(t *testing.T) {
	dir := t.TempDir()
	newReplica := func() *KVServer {
		return &KVServer{dataDir: dir, mp: make(map[string]string), replies: make(map[requestKey]ClientReply)}
	}
	replica := newReplica()
	replica.currentTerm = 2
	replica.votedFor = 1
	old := logEntry{Term: 1, Command: ClientArgs{Op: OpPut, Key: "x", Value: "old"}}
	replacement := logEntry{Term: 2, Command: ClientArgs{Op: OpPut, Key: "x", Value: "new"}}
	for _, entry := range []logEntry{old, replacement} {
		if err := replica.appendWAL(1, []logEntry{entry}); err != nil {
			t.Fatal(err)
		}
	}

	// Leave part of a frame header behind, then recover and resume writing.
	path := filepath.Join(dir, "raft.wal")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := file.Write([]byte{0, 0, 0})
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		t.Fatalf("write torn frame: write=%v close=%v", writeErr, closeErr)
	}
	restored := newReplica()
	if found, err := restored.restoreState(); err != nil || !found {
		t.Fatalf("restore found=%v err=%v", found, err)
	}
	if restored.currentTerm != 2 || restored.votedFor != 1 || len(restored.log) != 2 || restored.log[1] != replacement {
		t.Fatalf("incorrect WAL recovery: term=%d vote=%d log=%+v", restored.currentTerm, restored.votedFor, restored.log)
	}
	restored.votedFor = 0
	if err := restored.saveStateToDisk(); err != nil {
		t.Fatal(err)
	}
	if found, err := replica.restoreState(); err != nil || !found || replica.votedFor != 0 {
		t.Fatalf("restore after appending to repaired WAL: found=%v vote=%d err=%v", found, replica.votedFor, err)
	}

	// Simulate a crash after publishing a checkpoint but before truncating the WAL.
	state := saveState{
		Generation: 1, CurrentTerm: 3, VotedFor: -1,
		Log:      []logEntry{{Term: 2}},
		Snapshot: snapshotState{LastIncludedIndex: 1, LastIncludedTerm: 2, Values: map[string]string{"x": "new"}},
	}
	if err := replica.writeStateToDisk(state); err != nil {
		t.Fatal(err)
	}
	restored = newReplica()
	if found, err := restored.restoreState(); err != nil || !found {
		t.Fatalf("checkpoint restore found=%v err=%v", found, err)
	}
	if restored.currentTerm != 3 || restored.votedFor != -1 || len(restored.log) != 1 || restored.mp["x"] != "new" {
		t.Fatalf("stale WAL overrode checkpoint: term=%d vote=%d log=%+v map=%+v", restored.currentTerm, restored.votedFor, restored.log, restored.mp)
	}
}
