/*
yours_test.go

Put your own tests here. Replace the stub below with real end to
end tests as you build out the Clerk and server.
*/

package main

import (
	"testing"
	"time"
)

func TestLeaderCommitsOnlyWithCurrentTermMajority(t *testing.T) {
	kv := &KVServer{
		peers:       []string{"a", "b", "c"},
		currentTerm: 2,
		log:         []logEntry{{}, {Term: 1, Command: ClientArgs{Op: OpPut, Key: "x", Value: "7"}}, {Term: 2, Command: ClientArgs{Op: raftNoop}}},
		matchIndex:  []int{2, 1, 1},
		mp:          make(map[string]string),
		replies:     make(map[requestKey]ClientReply),
	}
	kv.advanceLeaderCommitLocked()
	if kv.commitIndex != 0 {
		t.Fatalf("committed without a majority in the current term: %d", kv.commitIndex)
	}
	kv.matchIndex[1] = 2
	kv.advanceLeaderCommitLocked()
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
