/*
p3.go

This is the only file you edit (plus yours_test.go for your own
tests). Add any helper types, fields, server to server RPC structs,
or package level variables you need. Do not change the signatures of
exported functions.

The skeleton below fixes only the client facing API and the
lifecycle (MakeKVServer, MakeClerk, Kill). The replication protocol
is your design.
*/

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/gob"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type requestKey struct {
	ClerkId ClerkId
	Seq     Seq
}

type Role int

const (
	Follower Role = 0
	Candidate Role = 1
	Leader Role = 2
)

const (
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutRandom = 300 * time.Millisecond
	voteRPCTimeout = 100 * time.Millisecond
	heartbeatInterval = 50 * time.Millisecond
	appendRPCTimeout = 100 * time.Millisecond
	raftNoop = "RaftNoop"
	snapshotInterval = 256
)

type logEntry struct {
	Term int
	Command ClientArgs
}

type walRecord struct {
	Generation  uint64
	CurrentTerm int
	VotedFor    int
	Offset      int
	Entries     []logEntry
}

type saveState struct {
	Generation uint64

	CurrentTerm int
	VotedFor int
	Log []logEntry
	Snapshot snapshotState
}

type snapshotState struct {
	LastIncludedIndex int
	LastIncludedTerm int
	Values map[string]string
	Replies map[requestKey]ClientReply
}

type RequestVoteArgs struct {
	Term int
	CandidateId int
	LastLogIndex int
	LastLogTerm int
}

type RequestVoteReply struct {
	Term int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []logEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	CompactedThrough int
}

type InstallSnapshotArgs struct {
	Term int
	Snapshot snapshotState
}

type InstallSnapshotReply struct {
	Term int
	Success bool
}

/*
KVServer is one server in the cluster. peers is the full list of
server RPC addresses including this one, and me is this server's
index into peers. dataDir is a directory on local disk you own; use
it for any persistent state your design needs (log, hard state,
snapshots, whatever).

A crashed server is "restarted" by throwing this object away and
constructing a new one with the same dataDir and the same peers
list.
*/
type KVServer struct {
	mu      sync.Mutex
	peers   []string
	me      int
	dataDir string
	dead    int32
	stopped chan struct{}

	/* Add your state here: the map, the dedup table, your log or
	   any other ordering structure, timers, goroutines. */
	mp      map[string]string
	replies map[requestKey]ClientReply

	currentTerm int
	votedFor int
	log []logEntry
	snapshot snapshotState
	walGeneration uint64

	role Role
	commitIndex int
	lastApplied int
	electionDeadline time.Time

	nextIndex []int
	matchIndex []int
	replicateWake []chan struct{}
	requestChanged chan struct{}
}

func (kv *KVServer) notifyRequest() {
	if kv.requestChanged != nil {
		close(kv.requestChanged)
		kv.requestChanged = nil
	}
}

func (kv *KVServer) lastLogIndex() int {
	return kv.snapshot.LastIncludedIndex + len(kv.log) - 1
}

func (kv *KVServer) logTerm(index int) (int, bool) {
	offset := index - kv.snapshot.LastIncludedIndex
	if offset < 0 || offset >= len(kv.log) {
		return 0, false
	}
	return kv.log[offset].Term, true
}

func (kv *KVServer) writeStateToDisk(state saveState) error {
	file, err := os.CreateTemp(kv.dataDir, "state-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()

	if err := gob.NewEncoder(file).Encode(state); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}

	target := filepath.Join(kv.dataDir, "state.gob")
	if err := os.Rename(file.Name(), target); err != nil {
		return err
	}

	return kv.syncDataDir()
}

func (kv *KVServer) syncDataDir() error {
	dir, err := os.Open(kv.dataDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (kv *KVServer) checkpoint(state saveState) error {
	state.Generation = kv.walGeneration + 1
	if err := kv.writeStateToDisk(state); err != nil {
		return err
	}
	kv.walGeneration = state.Generation

	file, err := os.OpenFile(filepath.Join(kv.dataDir, "raft.wal"), os.O_WRONLY, 0600)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Truncate(0); err != nil {
		return err
	}
	return file.Sync()
}

func (kv *KVServer) appendWAL(offset int, entries []logEntry) error {
	record := walRecord{
		Generation: kv.walGeneration, CurrentTerm: kv.currentTerm, VotedFor: kv.votedFor,
		Offset: offset, Entries: entries,
	}
	var frame bytes.Buffer
	frame.Write(make([]byte, 12))
	if err := gob.NewEncoder(&frame).Encode(record); err != nil {
		return err
	}
	raw := frame.Bytes()
	binary.BigEndian.PutUint64(raw[:8], uint64(len(raw)-12))
	binary.BigEndian.PutUint32(raw[8:12], crc32.ChecksumIEEE(raw[12:]))

	path := filepath.Join(kv.dataDir, "raft.wal")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
	created := os.IsNotExist(err)
	if created {
		file, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE|os.O_EXCL, 0600)
	}
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err := file.Write(raw); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if created {
		return kv.syncDataDir()
	}
	return nil
}

func (kv *KVServer) saveStateToDisk() error {
	return kv.appendWAL(0, nil)
}

func (kv *KVServer) replayWAL(state *saveState) (bool, error) {
	file, err := os.OpenFile(filepath.Join(kv.dataDir, "raft.wal"), os.O_RDWR, 0600)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return false, err
	}

	var header [12]byte
	var offset int64
	replayed := false
	for info.Size()-offset >= int64(len(header)) {
		if _, err := io.ReadFull(file, header[:]); err != nil {
			return false, err
		}
		size := binary.BigEndian.Uint64(header[:8])
		if size > uint64(info.Size()-offset-int64(len(header))) {
			break
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(file, payload); err != nil {
			return false, err
		}
		if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(header[8:]) {
			return false, fmt.Errorf("WAL checksum mismatch at byte %d", offset)
		}
		var record walRecord
		if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&record); err != nil {
			return false, err
		}
		offset += int64(len(header)) + int64(size)
		if record.Generation < state.Generation {
			continue
		}
		if record.Generation != state.Generation {
			return false, fmt.Errorf("WAL generation %d has no matching checkpoint", record.Generation)
		}
		if len(record.Entries) != 0 {
			if record.Offset < 1 || record.Offset > len(state.Log) {
				return false, fmt.Errorf("invalid WAL log offset %d", record.Offset)
			}
			state.Log = append(state.Log[:record.Offset], record.Entries...)
		}
		state.CurrentTerm = record.CurrentTerm
		state.VotedFor = record.VotedFor
		replayed = true
	}

	if offset != info.Size() {
		if err := file.Truncate(offset); err != nil {
			return false, err
		}
	}
	return replayed, file.Sync()
}

func (kv *KVServer) restoreState() (bool, error) {
	path := filepath.Join(kv.dataDir, "state.gob")
	file, err := os.Open(path)
	found := err == nil
	state := saveState{VotedFor: -1, Log: []logEntry{{Term: 0}}}
	if found {
		defer file.Close()
		state = saveState{}
	if err := gob.NewDecoder(file).Decode(&state); err != nil {
		return false, err
	}
	if len(state.Log) == 0 {
		return false, fmt.Errorf("saved log is missing its initial entry")
	}
	} else if !os.IsNotExist(err) {
		return false, err
	}
	replayed, err := kv.replayWAL(&state)
	if err != nil {
		return false, err
	}
	if err := kv.syncDataDir(); err != nil {
		return false, err
	}

	kv.currentTerm = state.CurrentTerm
	kv.votedFor = state.VotedFor
	kv.log = state.Log
	kv.snapshot = state.Snapshot
	kv.walGeneration = state.Generation
	kv.commitIndex = kv.snapshot.LastIncludedIndex
	kv.lastApplied = kv.snapshot.LastIncludedIndex
	for key, value := range kv.snapshot.Values {
		kv.mp[key] = value
	}
	for id, reply := range kv.snapshot.Replies {
		kv.replies[id] = reply
	}
	return found || replayed, nil
}

func (kv *KVServer) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	reply.Term = kv.currentTerm
	reply.VoteGranted = false

	if kv.isDead() {
		return fmt.Errorf("server is shut down")
	}

	if args.Term < kv.currentTerm {
		return nil
	}

	if args.Term > kv.currentTerm {
		kv.currentTerm = args.Term
		kv.votedFor = -1
		kv.role = Follower
		kv.notifyRequest()

		if err := kv.saveStateToDisk(); err != nil {
			kv.Kill()
			return err
		}
	}

	reply.Term = kv.currentTerm
	lastIndex := kv.lastLogIndex()
	lastTerm := kv.log[len(kv.log)-1].Term

	logUpToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)

	canVote := kv.votedFor == -1 || kv.votedFor == args.CandidateId

	if !canVote || !logUpToDate {
		return nil
	}

	kv.votedFor = args.CandidateId

	if err := kv.saveStateToDisk(); err != nil {
		kv.Kill()
		return err
	}

	kv.resetDeadline()
	reply.VoteGranted = true
	return nil
}

func (kv *KVServer) resetDeadline() {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		panic(err)
	}

	delay := electionTimeoutMin + time.Duration(binary.BigEndian.Uint64(buf[:])%uint64(electionTimeoutRandom))
	kv.electionDeadline = time.Now().Add(delay)
}

func (kv *KVServer) beginElection() (RequestVoteArgs, error) {
	if kv.isDead() {
		return RequestVoteArgs{}, fmt.Errorf("server is shut down")
	}

	kv.role = Candidate
	kv.votedFor = kv.me
	kv.currentTerm++
	kv.resetDeadline()

	if err := kv.saveStateToDisk(); err != nil {
		kv.Kill()
		return RequestVoteArgs{}, err
	}

	args := RequestVoteArgs{
		Term:         kv.currentTerm,
		CandidateId:  kv.me,
		LastLogIndex: kv.lastLogIndex(),
		LastLogTerm:  kv.log[len(kv.log)-1].Term,
	}

	return args, nil
}

func (kv *KVServer) sendRequestVote(peer int, args RequestVoteArgs,
) (RequestVoteReply, error) {
	var reply RequestVoteReply

	conn, err := net.DialTimeout(
		"tcp", kv.peers[peer], voteRPCTimeout,
	)
	if err != nil {
		return reply, err
	}

	client := rpc.NewClient(conn)
	defer client.Close()

	if err := conn.SetDeadline(time.Now().Add(voteRPCTimeout)); err != nil {
		return reply, err
	}

	err = client.Call("KVServer.RequestVote", args, &reply)
	return reply, err
}

func (kv *KVServer) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	*reply = AppendEntriesReply{Term: kv.currentTerm}
	if kv.isDead() {
		return fmt.Errorf("server is shut down")
	}
	if args.Term < kv.currentTerm {
		return nil
	}

	termChanged := args.Term > kv.currentTerm
	if termChanged {
		kv.currentTerm = args.Term
		kv.votedFor = -1
	}
	if kv.role != Follower {
		kv.role = Follower
		kv.notifyRequest()
	}
	kv.resetDeadline()
	reply.Term = kv.currentTerm

	prevTerm, found := kv.logTerm(args.PrevLogIndex)
	matches := found && prevTerm == args.PrevLogTerm

	var replacement []logEntry
	var replaceOffset int
	if matches {
		for offset, entry := range args.Entries {
			index := args.PrevLogIndex + 1 + offset
			localOffset := index - kv.snapshot.LastIncludedIndex
			if localOffset < len(kv.log) && kv.log[localOffset].Term == entry.Term {
				continue
			}
			replaceOffset = localOffset
			replacement = args.Entries[offset:]
			kv.log = append(kv.log[:localOffset], replacement...)
			break
		}
	}
	if termChanged || len(replacement) != 0 {
		if err := kv.appendWAL(replaceOffset, replacement); err != nil {
			kv.Kill()
			return err
		}
	}
	if matches {
		lastMatched := args.PrevLogIndex + len(args.Entries)
		kv.commitThrough(min(args.LeaderCommit, lastMatched))
		reply.Success = !kv.isDead()
	} else if args.PrevLogIndex < kv.snapshot.LastIncludedIndex {
		reply.CompactedThrough = kv.snapshot.LastIncludedIndex
	}
	return nil
}

func (kv *KVServer) InstallSnapshot(args InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	*reply = InstallSnapshotReply{Term: kv.currentTerm}
	if kv.isDead() {
		return fmt.Errorf("server is shut down")
	}
	if args.Term < kv.currentTerm {
		return nil
	}

	termChanged := args.Term > kv.currentTerm
	if termChanged {
		kv.currentTerm = args.Term
		kv.votedFor = -1
	}
	kv.role = Follower
	kv.resetDeadline()
	kv.notifyRequest()
	reply.Term = kv.currentTerm

	snapshot := args.Snapshot
	index := snapshot.LastIncludedIndex
	if index <= kv.lastApplied {
		if termChanged {
			if err := kv.saveStateToDisk(); err != nil {
				kv.Kill()
				return err
			}
		}
		reply.Success = true
		return nil
	}

	suffix := []logEntry{{Term: snapshot.LastIncludedTerm}}
	if term, found := kv.logTerm(index); found && term == snapshot.LastIncludedTerm {
		offset := index - kv.snapshot.LastIncludedIndex
		suffix = append(suffix, kv.log[offset+1:]...)
	}
	state := saveState{CurrentTerm: kv.currentTerm, VotedFor: kv.votedFor, Log: suffix, Snapshot: snapshot}
	if err := kv.checkpoint(state); err != nil {
		kv.Kill()
		return err
	}
	kv.snapshot = snapshot
	kv.log = suffix
	kv.commitIndex = index
	kv.lastApplied = index
	kv.mp = make(map[string]string, len(snapshot.Values))
	for key, value := range snapshot.Values {
		kv.mp[key] = value
	}
	kv.replies = make(map[requestKey]ClientReply, len(snapshot.Replies))
	for key, value := range snapshot.Replies {
		kv.replies[key] = value
	}
	reply.Success = true
	return nil
}

func (kv *KVServer) heartbeatLoop(peer int) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	var transport appendTransport
	defer transport.close()
	for {
		select {
		case <-ticker.C:
		case <-kv.replicateWake[peer]:
		case <-kv.stopped:
			return
		}
		if kv.isDead() {
			return
		}
		kv.replicateToPeer(peer, &transport)
	}
}

type appendTransport struct {
	conn net.Conn
	client *rpc.Client
}

func (transport *appendTransport) close() {
	if transport.client != nil {
		transport.client.Close()
		transport.client = nil
	}
}

func (transport *appendTransport) call(addr, method string, args, reply interface{}) error {
	if transport.client == nil {
		conn, err := net.DialTimeout("tcp", addr, appendRPCTimeout)
		if err != nil {
			return err
		}
		transport.conn = conn
		transport.client = rpc.NewClient(conn)
	}
	err := transport.conn.SetDeadline(time.Now().Add(appendRPCTimeout))
	if err == nil {
		err = transport.client.Call(method, args, reply)
	}
	if err != nil {
		transport.close()
	}
	return err
}

func (kv *KVServer) replicateToPeer(peer int, transport *appendTransport) {
	kv.mu.Lock()
	if kv.isDead() || kv.role != Leader {
		kv.mu.Unlock()
		transport.close()
		return
	}
	next := kv.nextIndex[peer]
	if next <= kv.snapshot.LastIncludedIndex {
		args := InstallSnapshotArgs{Term: kv.currentTerm, Snapshot: kv.snapshot}
		kv.mu.Unlock()

		var reply InstallSnapshotReply
		if err := transport.call(kv.peers[peer], "KVServer.InstallSnapshot", args, &reply); err != nil {
			return
		}
		kv.mu.Lock()
		defer kv.mu.Unlock()
		if kv.replicationReplyCurrent(args.Term, reply.Term) && reply.Success {
			kv.recordReplication(peer, args.Snapshot.LastIncludedIndex)
		}
		return
	}
	prevTerm, found := kv.logTerm(next - 1)
	if !found {
		kv.mu.Unlock()
		return
	}
	nextOffset := next - kv.snapshot.LastIncludedIndex
	args := AppendEntriesArgs{
		Term:         kv.currentTerm,
		PrevLogIndex: next - 1,
		PrevLogTerm:  prevTerm,
		Entries:      append([]logEntry(nil), kv.log[nextOffset:]...),
		LeaderCommit: kv.commitIndex,
	}
	kv.mu.Unlock()

	var reply AppendEntriesReply
	if err := transport.call(kv.peers[peer], "KVServer.AppendEntries", args, &reply); err != nil {
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	if !kv.replicationReplyCurrent(args.Term, reply.Term) {
		return
	}
	if reply.Success {
		kv.recordReplication(peer, args.PrevLogIndex + len(args.Entries))
	} else if reply.CompactedThrough >= next && reply.CompactedThrough <= kv.lastLogIndex() {
		kv.nextIndex[peer] = reply.CompactedThrough + 1
	} else {
		kv.nextIndex[peer] = max(1, next-1)
	}
}

func (kv *KVServer) replicationReplyCurrent(sentTerm, replyTerm int) bool {
	if kv.isDead() {
		return false
	}
	if replyTerm > kv.currentTerm {
		kv.currentTerm = replyTerm
		kv.votedFor = -1
		kv.role = Follower
		kv.notifyRequest()
		kv.resetDeadline()
		if err := kv.saveStateToDisk(); err != nil {
			kv.Kill()
		}
		return false
	}
	return kv.role == Leader && sentTerm == kv.currentTerm
}

func (kv *KVServer) recordReplication(peer, index int) {
	kv.matchIndex[peer] = max(kv.matchIndex[peer], index)
	kv.nextIndex[peer] = kv.matchIndex[peer] + 1
	kv.advanceLeaderCommit()
}

func (kv *KVServer) becomeLeader() {
	kv.role = Leader
	kv.nextIndex = make([]int, len(kv.peers))
	kv.matchIndex = make([]int, len(kv.peers))

	for peer := range kv.peers {
		kv.nextIndex[peer] = kv.lastLogIndex() + 1
	}

	kv.appendLeaderEntry(ClientArgs{Op: raftNoop})
}

func (kv *KVServer) appendLeaderEntry(args ClientArgs) bool {
	offset := len(kv.log)
	kv.log = append(kv.log, logEntry{Term: kv.currentTerm, Command: args})
	if err := kv.appendWAL(offset, kv.log[offset:]); err != nil {
		kv.Kill()
		return false
	}
	kv.matchIndex[kv.me] = kv.lastLogIndex()
	kv.advanceLeaderCommit()
	for _, wake := range kv.replicateWake {
		if wake != nil {
			select {
			case wake <- struct{}{}:
			default:
			}
		}
	}
	return true
}

func (kv *KVServer) advanceLeaderCommit() {
	majority := len(kv.peers)/2 + 1
	for index := kv.lastLogIndex(); index > kv.commitIndex; index-- {
		term, found := kv.logTerm(index)
		if !found || term != kv.currentTerm {
			break
		}
		replicas := 0
		for _, matched := range kv.matchIndex {
			if matched >= index {
				replicas++
			}
		}
		if replicas >= majority {
			kv.commitThrough(index)
			return
		}
	}
}

func (kv *KVServer) commitThrough(index int) {
	if index > kv.commitIndex {
		kv.commitIndex = index
		kv.applyCommitted()
		if kv.lastApplied-kv.snapshot.LastIncludedIndex >= snapshotInterval {
			if err := kv.compact(); err != nil {
				kv.Kill()
				return
			}
		}
		kv.notifyRequest()
	}
}

func (kv *KVServer) compact() error {
	index := kv.lastApplied
	if index <= kv.snapshot.LastIncludedIndex {
		return nil
	}

	term, found := kv.logTerm(index)
	if !found {
		return fmt.Errorf("snapshot index %d is outside the retained log", index)
	}

	values := make(map[string]string, len(kv.mp))
	for key, value := range kv.mp {
		values[key] = value
	}

	replies := make(map[requestKey]ClientReply, len(kv.replies))
	for id, reply := range kv.replies {
		replies[id] = reply
	}

	snapshot := snapshotState{
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
		Values:            values,
		Replies:           replies,
	}

	offset := index - kv.snapshot.LastIncludedIndex
	suffix := []logEntry{{Term: term}}
	suffix = append(suffix, kv.log[offset+1:]...)

	state := saveState{

		CurrentTerm: kv.currentTerm,
		VotedFor:    kv.votedFor,
		Log:         suffix,
		Snapshot:    snapshot,
	}
	if err := kv.checkpoint(state); err != nil {
		return err
	}

	kv.snapshot = snapshot
	kv.log = suffix
	return nil
}

func (kv *KVServer) getVotes(args RequestVoteArgs) {
	votes := 1
	kv.mu.Lock()
	if kv.isDead() || kv.role != Candidate || kv.currentTerm != args.Term {
		kv.mu.Unlock()
		return
	}

	if votes >= len(kv.peers)/2 + 1 {
		kv.becomeLeader()
		kv.mu.Unlock()
		return
	}
	kv.mu.Unlock()

	for peer := range kv.peers {
		if peer == kv.me {
			continue
		}

		go func(peer int) {
			reply, err := kv.sendRequestVote(peer, args)
			if err != nil {
				return
			}

			kv.mu.Lock()
			defer kv.mu.Unlock()

			if kv.isDead() {
				return
			}

			if reply.Term > kv.currentTerm {
				kv.currentTerm = reply.Term
				kv.votedFor = -1
				kv.role = Follower
				kv.notifyRequest()

				if err := kv.saveStateToDisk(); err != nil {
					kv.Kill()
				}
				return
			}

			if kv.role != Candidate || kv.currentTerm != args.Term {
				return
			}

			if reply.Term == args.Term && reply.VoteGranted {
				votes++
				if votes >= len(kv.peers)/2 + 1 {
					kv.becomeLeader()
				}
			}
		}(peer)
	}
}

/*
MakeKVServer constructs this server. It must restore from dataDir if
there is saved state. Return promptly; put long running work in
goroutines spawned here.
*/
func MakeKVServer(peers []string, me int, dataDir string) *KVServer {
	kv := &KVServer{peers: peers, me: me, dataDir: dataDir, stopped: make(chan struct{})}
	kv.mp = make(map[string]string)
	kv.replies = make(map[requestKey]ClientReply)

	kv.role = Follower
	kv.votedFor = -1
	kv.log = []logEntry{{Term: 0}}

	if err := os.MkdirAll(dataDir, 0700); err != nil {
		panic(err)
	}

	_, err := kv.restoreState()
	if err != nil {
		panic(err)
	}
	kv.resetDeadline()
	kv.replicateWake = make([]chan struct{}, len(kv.peers))
	for peer := range kv.peers {
		if peer != kv.me {
			kv.replicateWake[peer] = make(chan struct{}, 1)
		}
	}
	go kv.electionLoop()
	for peer := range kv.peers {
		if peer != kv.me {
			go kv.heartbeatLoop(peer)
		}
	}
	return kv
}

func (kv *KVServer) electionLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		if kv.isDead() {
			return
		}
		kv.mu.Lock()
		if kv.role == Leader || time.Now().Before(kv.electionDeadline) {
			kv.mu.Unlock()
			continue
		}
		args, err := kv.beginElection()
		kv.mu.Unlock()
		if err != nil {
			return
		}
		kv.getVotes(args)
	}
}

/*
ClientRequest handles Get, Put, and Append. Your implementation
decides when to accept, when to reject with ErrWrongLeader, and how
to produce the reply. At most once semantics keyed on (ClerkId, Seq)
are required: a retried request with the same key returns the same
reply as the first time.
*/
func (kv *KVServer) applyCommitted() {
	for kv.lastApplied < kv.commitIndex {
		index := kv.lastApplied + 1
		offset := index - kv.snapshot.LastIncludedIndex
		args := kv.log[offset].Command
		if args.Op != raftNoop {
			kv.applyCommand(args)
		}
		kv.lastApplied = index
	}
}

func (kv *KVServer) applyCommand(args ClientArgs) ClientReply {
	id := requestKey{ClerkId: args.ClerkId, Seq: args.Seq}
	if cached, found := kv.replies[id]; found {
		return cached
	}
	result := ClientReply{Err: OK}
	switch args.Op {
	case OpGet:
		value, found := kv.mp[args.Key]
		if found {
			result.Value = value
		} else {
			result.Err = ErrNoKey
		}
	case OpPut:
		kv.mp[args.Key] = args.Value
	case OpAppend:
		prior := kv.mp[args.Key]
		kv.mp[args.Key] = prior + args.Value
		result.Value = prior
	}

	kv.replies[id] = result
	return result
}

func (kv *KVServer) ClientRequest(args ClientArgs, reply *ClientReply) error {
	id := requestKey{ClerkId: args.ClerkId, Seq: args.Seq}

	kv.mu.Lock()
	if kv.isDead() {
		kv.mu.Unlock()
		*reply = ClientReply{Err: ErrShutdown}
		return nil
	}
	if kv.role != Leader {
		kv.mu.Unlock()
		*reply = ClientReply{Err: ErrWrongLeader}
		return nil
	}

	switch args.Op {
	case OpGet, OpPut, OpAppend:
	default:
		kv.mu.Unlock()
		return fmt.Errorf("unsupported client operation %q", args.Op)
	}

	if cached, found := kv.replies[id]; found {
		kv.mu.Unlock()
		*reply = cached
		return nil
	}

	term := kv.currentTerm
	if !kv.appendLeaderEntry(args) {
		kv.mu.Unlock()
		*reply = ClientReply{Err: ErrShutdown}
		return nil
	}
	kv.mu.Unlock()

	deadline := time.NewTimer(750 * time.Millisecond)
	defer deadline.Stop()

	for {
		kv.mu.Lock()
		dead := kv.isDead()
		cached, applied := kv.replies[id]
		stillLeader := kv.role == Leader && kv.currentTerm == term
		var changed <-chan struct{}
		if !dead && !applied && stillLeader {
			if kv.requestChanged == nil {
				kv.requestChanged = make(chan struct{})
			}
			changed = kv.requestChanged
		}
		kv.mu.Unlock()

		switch {
		case dead:
			*reply = ClientReply{Err: ErrShutdown}
			return nil
		case applied:
			*reply = cached
			return nil
		case !stillLeader:
			*reply = ClientReply{Err: ErrWrongLeader}
			return nil
		}

		select {
		case <-changed:
		case <-kv.stopped:
		case <-deadline.C:
			*reply = ClientReply{Err: ErrTimeout}
			return nil
		}
	}
}

/*
Kill marks this server dead. Goroutines should notice via
kv.isDead() and exit. RPC handlers should return ErrShutdown after
Kill.
*/
func (kv *KVServer) Kill() {
	if atomic.SwapInt32(&kv.dead, 1) == 0 && kv.stopped != nil {
		close(kv.stopped)
	}
}

func (kv *KVServer) isDead() bool {
	return atomic.LoadInt32(&kv.dead) != 0
}

/*
Clerk is the client side helper. It hides which server is currently
leader, retries on timeouts, and guarantees at most once via
(ClerkId, Seq).

Given the full server list, a sensible Clerk remembers the last
known leader and tries it first before probing others.
*/
type Clerk struct {
	mu      sync.Mutex
	servers []string
	id      ClerkId
	seq     uint64
	leader  int
	client  *rpc.Client
	conn    net.Conn

	/* Add your state here. */
}

func generateClerkId() ClerkId {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		panic(err)
	}
	return ClerkId(binary.BigEndian.Uint64(buf[:]))
}

/*
MakeClerk returns a new Clerk. ClerkId must be unique across all
client processes that will ever share this cluster. A random 64 bit
value from crypto/rand is the usual answer. A per process counter
alone is not enough; see the P2 Piazza thread.
*/
func MakeClerk(servers []string) *Clerk {
	ck := &Clerk{servers: servers}
	ck.id = generateClerkId()
	return ck
}

/*
nextSeq returns a fresh per clerk sequence number. A retry reuses
the Seq of the original.
*/
func (ck *Clerk) nextSeq() Seq {
	return Seq(atomic.AddUint64(&ck.seq, 1))
}

/*
Get returns the current value for key, or "" if missing. Keeps
retrying through timeouts and leader changes. Must be linearizable
with respect to Puts and Appends.
*/
func (ck *Clerk) Get(key string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	seq := ck.nextSeq()
	args := ClientArgs{Key: key, ClerkId: ck.id, Seq: seq, Op: OpGet}
	for {
		var reply ClientReply

		if ck.client == nil {
			conn, err := net.DialTimeout("tcp", ck.servers[ck.leader], time.Second)
			if err == nil {
				ck.conn = conn
				ck.client = rpc.NewClient(conn)

			} else {
				ck.leader = (ck.leader+1) % len(ck.servers)
				time.Sleep(50 * time.Millisecond)
				continue
			}
		}

		err := ck.conn.SetDeadline(time.Now().Add(time.Second))
		if err == nil {
			err = ck.client.Call("KVServer.ClientRequest", args, &reply)
		}

		if err == nil {
			switch reply.Err {
			case OK:
				return reply.Value
			case ErrNoKey:
				return ""
			}
		}

		// failed
		ck.client.Close()
		ck.client = nil
		ck.conn = nil
		ck.leader = (ck.leader+1) % len(ck.servers)
		time.Sleep(50 * time.Millisecond)

	}
}

/* Put overwrites the value for key. */
func (ck *Clerk) Put(key, value string) {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	seq := ck.nextSeq()
	args := ClientArgs{Key: key, Value: value, ClerkId: ck.id, Seq: seq, Op: OpPut}
	for {
		var reply ClientReply

		if ck.client == nil {
			conn, err := net.DialTimeout("tcp", ck.servers[ck.leader], time.Second)
			if err == nil {
				ck.conn = conn
				ck.client = rpc.NewClient(conn)

			} else {
				ck.leader = (ck.leader+1) % len(ck.servers)
				time.Sleep(50 * time.Millisecond)
				continue
			}
		}

		err := ck.conn.SetDeadline(time.Now().Add(time.Second))
		if err == nil {
			err = ck.client.Call("KVServer.ClientRequest", args, &reply)
		}

		if err == nil && reply.Err == OK{
			return
		}

		// failed
		ck.client.Close()
		ck.client = nil
		ck.conn = nil
		ck.leader = (ck.leader+1) % len(ck.servers)
		time.Sleep(50 * time.Millisecond)

	}
}

/*
Append concatenates value to the current value for key and returns
the prior value (the value before this append was applied). A
retried Append must return the same prior value the first attempt
returned.
*/
func (ck *Clerk) Append(key, value string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	seq := ck.nextSeq()
	args := ClientArgs{Key: key, Value: value, ClerkId: ck.id, Seq: seq, Op: OpAppend}
	for {
		var reply ClientReply

		if ck.client == nil {
			conn, err := net.DialTimeout("tcp", ck.servers[ck.leader], time.Second)
			if err == nil {
				ck.conn = conn
				ck.client = rpc.NewClient(conn)

			} else {
				ck.leader = (ck.leader+1) % len(ck.servers)
				time.Sleep(50 * time.Millisecond)
				continue
			}
		}

		err := ck.conn.SetDeadline(time.Now().Add(time.Second))
		if err == nil {
			err = ck.client.Call("KVServer.ClientRequest", args, &reply)
		}

		if err == nil && reply.Err == OK{
			return reply.Value
		}

		// failed
		ck.client.Close()
		ck.client = nil
		ck.conn = nil
		ck.leader = (ck.leader+1) % len(ck.servers)
		time.Sleep(50 * time.Millisecond)

	}
}

func main() {
	mode := flag.String("mode", "", "kvserver | clerk")
	addr := flag.String("addr", "", "kvserver: this server's RPC address, e.g. localhost:9001")
	me := flag.Int("me", -1, "kvserver: this server's index into -peers")
	peersCSV := flag.String("peers", "", "kvserver / clerk: comma-separated full peer list")
	dataDir := flag.String("data", "", "kvserver: directory for persistent state (created if missing)")

	op := flag.String("op", "", "clerk: get | put | append")
	key := flag.String("key", "", "clerk: key")
	val := flag.String("val", "", "clerk: value for put/append")
	flag.Parse()

	switch *mode {
	case "kvserver":
		if *addr == "" || *me < 0 || *peersCSV == "" || *dataDir == "" {
			die("kvserver mode needs -addr -me -peers -data")
		}
		kv := MakeKVServer(splitCSV(*peersCSV), *me, *dataDir)
		rpc.Register(kv)
		serveForever(*addr)
	case "clerk":
		if *peersCSV == "" || *op == "" || *key == "" {
			die("clerk mode needs -peers -op -key")
		}
		ck := MakeClerk(splitCSV(*peersCSV))
		switch *op {
		case "get":
			fmt.Println(ck.Get(*key))
		case "put":
			ck.Put(*key, *val)
		case "append":
			fmt.Println(ck.Append(*key, *val))
		default:
			die("unknown -op: " + *op)
		}
	default:
		die("set -mode to kvserver or clerk")
	}
}

func die(msg string) {
	fmt.Fprintln(os.Stderr, msg)
	os.Exit(2)
}

/* net.Listen on tcp addr, loop over rpc.Accept. */
func serveForever(addr string) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		die(fmt.Sprintf("listen: %v", err))
	}
	defer listener.Close()

	for {
		conn, err := listener.Accept()
		if err != nil {
			die(fmt.Sprintf("accept: %v", err))
		}

		go rpc.ServeConn(conn)
	}
}

/* Split a comma separated string, trim whitespace. */
func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}
