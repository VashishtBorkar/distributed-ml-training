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
	"crypto/rand"
	"encoding/binary"
	"flag"
	"fmt"
	"net/rpc"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type requestKey struct {
	ClerkId ClerkId
	Seq     Seq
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

	/* Add your state here: the map, the dedup table, your log or
	   any other ordering structure, timers, goroutines. */
	mp      map[string]string
	replies map[requestKey]ClientReply
}

/*
MakeKVServer constructs this server. It must restore from dataDir if
there is saved state. Return promptly; put long running work in
goroutines spawned here.
*/
func MakeKVServer(peers []string, me int, dataDir string) *KVServer {
	kv := &KVServer{peers: peers, me: me, dataDir: dataDir}
	kv.mp = make(map[string]string)
	kv.replies = make(map[requestKey]ClientReply)
	panic("not implemented yet")
}

/*
ClientRequest handles Get, Put, and Append. Your implementation
decides when to accept, when to reject with ErrWrongLeader, and how
to produce the reply. At most once semantics keyed on (ClerkId, Seq)
are required: a retried request with the same key returns the same
reply as the first time.
*/
func (kv *KVServer) ClientRequest(args ClientArgs, reply *ClientReply) error {
	panic("not implemented yet")
}

/*
Kill marks this server dead. Goroutines should notice via
kv.isDead() and exit. RPC handlers should return ErrShutdown after
Kill.
*/
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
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
	panic("not implemented yet")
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
	panic("not implemented yet")
}
