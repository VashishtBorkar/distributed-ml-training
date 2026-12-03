/*
yours_test.go

Put your own tests here. Replace the stub below with real end to
end tests as you build out the Clerk and server.
*/

package main

import "testing"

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
