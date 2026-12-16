package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/raft-kv/kvclient"
	"github.com/raft-kv/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type testNode struct {
	id         int
	srv        *server
	grpcSrv    *grpc.Server
	lis        *bufconn.Listener
	clientConn *grpc.ClientConn
	kvClient   pb.KVStoreClient
}

type testCluster struct {
	t        testing.TB
	mu       sync.Mutex
	dataDirs map[int]string
	nodes    map[int]*testNode
	isolated map[int]bool
}

func newTestCluster(t testing.TB) *testCluster {
	t.Helper()
	// Silence verbose server logs during -count=20 race runs unless debugging.
	origOut := log.Writer()
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(origOut) })

	c := &testCluster{
		t: t,
		dataDirs: map[int]string{
			1: t.TempDir(),
			2: t.TempDir(),
			3: t.TempDir(),
		},
		nodes:    make(map[int]*testNode),
		isolated: make(map[int]bool),
	}
	t.Cleanup(c.stopAll)
	return c
}

func (c *testCluster) startAll() {
	for id := 1; id <= 3; id++ {
		c.startNode(id)
	}
}

func (c *testCluster) dialer(ctx context.Context, addr string) (net.Conn, error) {
	idStr := strings.TrimPrefix(addr, "node")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		return nil, fmt.Errorf("invalid target addr %q: %w", addr, err)
	}
	c.mu.Lock()
	n := c.nodes[id]
	c.mu.Unlock()
	if n == nil || n.lis == nil {
		return nil, errors.New("target node is stopped")
	}
	return n.lis.DialContext(ctx)
}

func (c *testCluster) peerInterceptor(fromID int) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		idStr := strings.TrimPrefix(cc.Target(), "passthrough:///node")
		toID, _ := strconv.Atoi(idStr)
		if c.isBlocked(fromID, toID) {
			return status.Error(codes.Unavailable, "network partitioned")
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func (c *testCluster) isBlocked(a, b int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.isolated[a] || c.isolated[b]
}

func (c *testCluster) startNode(id int) {
	c.t.Helper()

	srv := newServer(id, fmt.Sprintf("%d", 8000+id), c.dataDirs[id])
	if err := srv.readPersistedState(); err != nil {
		c.t.Fatalf("node %d readPersistedState failed: %v", id, err)
	}

	peerAddrs := make(map[int]string)
	for pid := 1; pid <= 3; pid++ {
		if pid == id {
			continue
		}
		peerAddrs[pid] = fmt.Sprintf("passthrough:///node%d", pid)
	}

	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(c.dialer),
		grpc.WithUnaryInterceptor(c.peerInterceptor(id)),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  10 * time.Millisecond,
				Multiplier: 1.5,
				Jitter:     0.2,
				MaxDelay:   50 * time.Millisecond,
			},
			MinConnectTimeout: 100 * time.Millisecond,
		}),
	}
	if err := srv.connectPeersWithOptions(peerAddrs, dialOpts...); err != nil {
		c.t.Fatalf("node %d connectPeers failed: %v", id, err)
	}

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	pb.RegisterKVStoreServer(grpcSrv, srv)
	pb.RegisterRaftServiceServer(grpcSrv, srv)

	clientConn, err := grpc.NewClient(
		fmt.Sprintf("passthrough:///node%d", id),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(c.dialer),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  10 * time.Millisecond,
				Multiplier: 1.5,
				Jitter:     0.2,
				MaxDelay:   50 * time.Millisecond,
			},
			MinConnectTimeout: 100 * time.Millisecond,
		}),
	)
	if err != nil {
		c.t.Fatalf("node %d test client dial failed: %v", id, err)
	}

	c.mu.Lock()
	c.nodes[id] = &testNode{
		id:         id,
		srv:        srv,
		grpcSrv:    grpcSrv,
		lis:        lis,
		clientConn: clientConn,
		kvClient:   pb.NewKVStoreClient(clientConn),
	}
	c.mu.Unlock()

	go srv.electionLoop()
	go srv.applyLoop()
	go func() {
		_ = grpcSrv.Serve(lis)
	}()
}

func (c *testCluster) stopNode(id int) {
	c.mu.Lock()
	n := c.nodes[id]
	if n == nil {
		c.mu.Unlock()
		return
	}
	delete(c.nodes, id)
	c.mu.Unlock()

	_ = n.clientConn.Close()
	n.grpcSrv.Stop()
	_ = n.lis.Close()
	n.srv.stop()
}

func (c *testCluster) stopAll() {
	c.mu.Lock()
	ids := make([]int, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		c.stopNode(id)
	}
}

func (c *testCluster) isolate(id int) {
	c.mu.Lock()
	c.isolated[id] = true
	c.mu.Unlock()
}

func (c *testCluster) reconnect(id int) {
	c.mu.Lock()
	delete(c.isolated, id)
	c.mu.Unlock()
}

func (c *testCluster) client(id int) pb.KVStoreClient {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.nodes[id]
	if n == nil {
		c.t.Fatalf("node %d is not running", id)
	}
	return n.kvClient
}

func (c *testCluster) nodeServer(id int) *server {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.nodes[id]
	if n == nil {
		return nil
	}
	return n.srv
}

// waitForLeader waits until an active, non-isolated leader has committed in its current term.
func (c *testCluster) waitForLeader(exclude ...int) (int, int32) {
	c.t.Helper()
	excluded := make(map[int]bool)
	for _, id := range exclude {
		excluded[id] = true
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		running := make([]*testNode, 0, len(c.nodes))
		for id, n := range c.nodes {
			if c.isolated[id] || excluded[id] {
				continue
			}
			running = append(running, n)
		}
		c.mu.Unlock()

		leadersByTerm := make(map[int32][]int)
		var readyLeader int
		var readyTerm int32
		for _, n := range running {
			n.srv.mu.Lock()
			role := n.srv.role
			term := n.srv.currentTerm
			committedInTerm := n.srv.commitIndex > 0 &&
				n.srv.commitIndex >= n.srv.lastIncludedIndex &&
				n.srv.commitIndex <= n.srv.lastLogIndex() &&
				n.srv.logTerm(n.srv.commitIndex) == term
			n.srv.mu.Unlock()
			if role == Leader {
				leadersByTerm[term] = append(leadersByTerm[term], n.id)
				if committedInTerm {
					readyLeader = n.id
					readyTerm = term
				}
			}
		}
		for term, ids := range leadersByTerm {
			if len(ids) > 1 {
				c.t.Fatalf("multiple leaders %v elected in term %d", ids, term)
			}
		}
		if readyLeader != 0 {
			return readyLeader, readyTerm
		}
		time.Sleep(15 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for leader")
	return 0, 0
}

func (c *testCluster) mustPut(nodeID int, key, val string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := c.client(nodeID).Put(ctx, &pb.PutRequest{Key: key, Value: val})
	if err != nil {
		c.t.Fatalf("Put(%q, %q) via node %d failed: %v", key, val, nodeID, err)
	}
	if !resp.Success {
		c.t.Fatalf("Put(%q, %q) via node %d returned Success=false: %s", key, val, nodeID, resp.Message)
	}
}

func (c *testCluster) mustDelete(nodeID int, key string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := c.client(nodeID).Delete(ctx, &pb.DeleteRequest{Key: key})
	if err != nil {
		c.t.Fatalf("Delete(%q) via node %d failed: %v", key, nodeID, err)
	}
	if !resp.Success {
		c.t.Fatalf("Delete(%q) via node %d returned Success=false: %s", key, nodeID, resp.Message)
	}
}

func (c *testCluster) mustGet(nodeID int, key string) (string, bool) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := c.client(nodeID).Get(ctx, &pb.GetRequest{Key: key})
	if err != nil {
		c.t.Fatalf("Get(%q) via node %d failed: %v", key, nodeID, err)
	}
	return resp.Value, resp.Found
}

func TestCluster_OneLeaderPerTerm(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	leadersByTerm := make(map[int32]map[int]bool)
	recordLeaders := func() {
		for id := 1; id <= 3; id++ {
			srv := c.nodeServer(id)
			if srv == nil {
				continue
			}
			srv.mu.Lock()
			role := srv.role
			term := srv.currentTerm
			srv.mu.Unlock()
			if role == Leader {
				if leadersByTerm[term] == nil {
					leadersByTerm[term] = make(map[int]bool)
				}
				leadersByTerm[term][id] = true
				if len(leadersByTerm[term]) > 1 {
					t.Fatalf("multiple leaders in term %d: %v", term, leadersByTerm[term])
				}
			}
		}
	}

	l1, t1 := c.waitForLeader()
	recordLeaders()

	// Observe over several heartbeat intervals
	for i := 0; i < 10; i++ {
		recordLeaders()
		time.Sleep(20 * time.Millisecond)
	}

	// Stop L1 to force another election and check uniqueness across terms
	c.stopNode(l1)
	l2, t2 := c.waitForLeader(l1)
	recordLeaders()

	if l2 == l1 {
		t.Fatalf("expected new leader different from stopped node %d", l1)
	}
	if t2 <= t1 {
		t.Fatalf("expected new leader term > %d, got %d", t1, t2)
	}
	for term, ids := range leadersByTerm {
		if len(ids) > 1 {
			t.Fatalf("multiple leaders in term %d: %v", term, ids)
		}
	}
}

func TestCluster_WritesReplicateToAllNodes(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	leaderID, _ := c.waitForLeader()
	followerID := (leaderID % 3) + 1

	// Ensure followerID has heard from the leader so forwarding succeeds deterministically.
	followerSrv := c.nodeServer(followerID)
	dl := time.Now().Add(2 * time.Second)
	for time.Now().Before(dl) {
		followerSrv.mu.Lock()
		lid := followerSrv.leaderId
		followerSrv.mu.Unlock()
		if lid == leaderID {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	c.mustPut(leaderID, "alpha", "1")
	c.mustPut(followerID, "beta", "2") // forwarded from follower to leader
	c.mustPut(leaderID, "gamma", "3")
	c.mustDelete(followerID, "alpha")

	leaderSrv := c.nodeServer(leaderID)
	leaderSrv.mu.Lock()
	targetCommit := leaderSrv.commitIndex
	leaderSrv.mu.Unlock()

	// Wait for all 3 nodes to apply up to targetCommit
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		allCaughtUp := true
		for id := 1; id <= 3; id++ {
			srv := c.nodeServer(id)
			srv.mu.Lock()
			applied := srv.lastApplied
			srv.mu.Unlock()
			if applied < targetCommit {
				allCaughtUp = false
				break
			}
		}
		if allCaughtUp {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	for id := 1; id <= 3; id++ {
		srv := c.nodeServer(id)
		srv.mu.Lock()
		applied := srv.lastApplied
		srv.mu.Unlock()
		if applied < targetCommit {
			t.Fatalf("node %d did not apply up to %d (lastApplied=%d)", id, targetCommit, applied)
		}
		if _, found := srv.kv.Get("alpha"); found {
			t.Fatalf("node %d still has deleted key alpha", id)
		}
		if v, found := srv.kv.Get("beta"); !found || v != "2" {
			t.Fatalf("node %d expected beta=2, got %q (found=%v)", id, v, found)
		}
		if v, found := srv.kv.Get("gamma"); !found || v != "3" {
			t.Fatalf("node %d expected gamma=3, got %q (found=%v)", id, v, found)
		}
	}
}

func TestCluster_NewLeaderAfterLeaderStopsNoDataLoss(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	l1, _ := c.waitForLeader()
	c.mustPut(l1, "k1", "v1")
	c.mustPut(l1, "k2", "v2")
	c.mustPut(l1, "k3", "v3")

	c.stopNode(l1)
	l2, _ := c.waitForLeader(l1)
	if l2 == l1 {
		t.Fatalf("expected a new leader, got %d", l2)
	}

	for _, kv := range [][2]string{{"k1", "v1"}, {"k2", "v2"}, {"k3", "v3"}} {
		v, found := c.mustGet(l2, kv[0])
		if !found || v != kv[1] {
			t.Fatalf("after leader failover, expected %s=%s, got %q (found=%v)", kv[0], kv[1], v, found)
		}
	}

	c.mustPut(l2, "k4", "v4")
	if v, found := c.mustGet(l2, "k4"); !found || v != "v4" {
		t.Fatalf("expected k4=v4 after failover, got %q (found=%v)", v, found)
	}
}

func TestCluster_DataSurvivesFullRestart(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	l1, _ := c.waitForLeader()
	c.mustPut(l1, "persist1", "val1")
	c.mustPut(l1, "persist2", "val2")
	c.mustPut(l1, "persist1", "val1-updated")
	c.mustPut(l1, "temp", "gone")
	c.mustDelete(l1, "temp")

	// Stop every node completely
	c.stopAll()

	// Restart entire cluster using the same temporary data directories
	c.startAll()
	l2, _ := c.waitForLeader()

	if v, found := c.mustGet(l2, "persist1"); !found || v != "val1-updated" {
		t.Fatalf("expected persist1=val1-updated after full restart, got %q (found=%v)", v, found)
	}
	if v, found := c.mustGet(l2, "persist2"); !found || v != "val2" {
		t.Fatalf("expected persist2=val2 after full restart, got %q (found=%v)", v, found)
	}
	if v, found := c.mustGet(l2, "temp"); found {
		t.Fatalf("expected temp to remain deleted after full restart, got %q", v)
	}
}

func TestCluster_IsolatedOldLeaderCannotServeReadsOrCommitWrites(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	l1, _ := c.waitForLeader()
	c.mustPut(l1, "shared", "old")

	// Partition l1 away from the other two nodes
	c.isolate(l1)

	// Remaining majority elects a new leader and commits newer data
	l2, _ := c.waitForLeader(l1)
	c.mustPut(l2, "shared", "new")
	c.mustPut(l2, "only-majority", "yes")

	// Isolated old leader must return an error on Get, not stale "old"
	getCtx, getCancel := context.WithTimeout(context.Background(), time.Second)
	defer getCancel()
	if resp, err := c.client(l1).Get(getCtx, &pb.GetRequest{Key: "shared"}); err == nil {
		t.Fatalf("expected Get on isolated old leader %d to fail, got resp=%+v", l1, resp)
	}

	// Isolated old leader must not commit writes
	putCtx, putCancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer putCancel()
	resp, err := c.client(l1).Put(putCtx, &pb.PutRequest{Key: "split-brain", Value: "bad"})
	if err == nil && resp.Success {
		t.Fatalf("expected Put on isolated old leader %d to fail, got success", l1)
	}

	// Majority cluster must have committed only the majority writes
	if v, found := c.mustGet(l2, "shared"); !found || v != "new" {
		t.Fatalf("expected shared=new on new leader, got %q (found=%v)", v, found)
	}
	if _, found := c.mustGet(l2, "split-brain"); found {
		t.Fatalf("isolated leader write unexpectedly appeared on majority")
	}
}

func TestCluster_LaggingFollowerCatchesUp(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	l1, _ := c.waitForLeader()
	c.mustPut(l1, "init", "ok")

	followerID := (l1 % 3) + 1
	c.isolate(followerID)

	const numWrites = 25
	for i := 0; i < numWrites; i++ {
		c.mustPut(l1, fmt.Sprintf("lag-%d", i), fmt.Sprintf("val-%d", i))
	}
	c.mustDelete(l1, "lag-0")

	// Reconnect lagging follower and wait for it to catch up to the committed index.
	// Note: its election timeouts during isolation may trigger a new term and re-election.
	c.reconnect(followerID)

	leaderSrv := c.nodeServer(l1)
	leaderSrv.mu.Lock()
	targetCommit := leaderSrv.commitIndex
	leaderSrv.mu.Unlock()

	followerSrv := c.nodeServer(followerID)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		followerSrv.mu.Lock()
		applied := followerSrv.lastApplied
		followerSrv.mu.Unlock()
		if applied >= targetCommit {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	followerSrv.mu.Lock()
	applied := followerSrv.lastApplied
	followerSrv.mu.Unlock()
	if applied < targetCommit {
		t.Fatalf("lagging follower %d failed to catch up: lastApplied=%d < targetCommit=%d", followerID, applied, targetCommit)
	}

	if v, found := followerSrv.kv.Get("init"); !found || v != "ok" {
		t.Fatalf("follower %d missing init=ok (got %q, found=%v)", followerID, v, found)
	}
	if _, found := followerSrv.kv.Get("lag-0"); found {
		t.Fatalf("follower %d still has deleted key lag-0", followerID)
	}
	for i := 1; i < numWrites; i++ {
		k := fmt.Sprintf("lag-%d", i)
		want := fmt.Sprintf("val-%d", i)
		if v, found := followerSrv.kv.Get(k); !found || v != want {
			t.Fatalf("follower %d expected %s=%s, got %q (found=%v)", followerID, k, want, v, found)
		}
	}

	// Find the settled current leader after catch-up, then isolate the third node
	// so the current leader and caught-up follower form a 2-of-3 quorum.
	curLeader, _ := c.waitForLeader()
	var otherID int
	for id := 1; id <= 3; id++ {
		if id != curLeader && id != followerID {
			otherID = id
			break
		}
	}
	if otherID == 0 {
		for id := 1; id <= 3; id++ {
			if id != curLeader {
				otherID = id
				break
			}
		}
	}
	c.isolate(otherID)
	if v, found := c.mustGet(curLeader, fmt.Sprintf("lag-%d", numWrites-1)); !found || v != fmt.Sprintf("val-%d", numWrites-1) {
		t.Fatalf("expected linearizable read with caught-up follower in quorum, got %q (found=%v)", v, found)
	}
	c.mustPut(curLeader, "post-catchup", "yes")
}

func TestCluster_ChunkedReplicationAndInstallSnapshot(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	// Configure small AppendEntries chunk limits and aggressive snapshot threshold
	for id := 1; id <= 3; id++ {
		srv := c.nodeServer(id)
		srv.mu.Lock()
		srv.maxAppendEntries = 5
		srv.maxAppendBytes = 256
		srv.snapshotThreshold = 15
		srv.mu.Unlock()
	}

	l1, _ := c.waitForLeader()
	followerID := (l1 % 3) + 1
	c.isolate(followerID)

	const totalWrites = 40
	for i := 0; i < totalWrites; i++ {
		c.mustPut(l1, fmt.Sprintf("snap-key-%02d", i), fmt.Sprintf("snap-val-%02d", i))
	}

	// Verify leader actually compacted its log via snapshot
	leaderSrv := c.nodeServer(l1)
	deadline := time.Now().Add(3 * time.Second)
	var snapIdx int
	for time.Now().Before(deadline) {
		leaderSrv.mu.Lock()
		snapIdx = leaderSrv.lastIncludedIndex
		leaderSrv.mu.Unlock()
		if snapIdx >= 15 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if snapIdx < 15 {
		t.Fatalf("expected leader to compact log via snapshot, got lastIncludedIndex=%d", snapIdx)
	}

	// Reconnect lagging follower; it must receive InstallSnapshot and remaining AppendEntries chunks
	c.reconnect(followerID)

	leaderSrv.mu.Lock()
	targetCommit := leaderSrv.commitIndex
	leaderSrv.mu.Unlock()

	followerSrv := c.nodeServer(followerID)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		followerSrv.mu.Lock()
		applied := followerSrv.lastApplied
		fSnap := followerSrv.lastIncludedIndex
		followerSrv.mu.Unlock()
		if applied >= targetCommit && fSnap >= snapIdx {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	followerSrv.mu.Lock()
	applied := followerSrv.lastApplied
	fSnap := followerSrv.lastIncludedIndex
	followerSrv.mu.Unlock()
	if applied < targetCommit || fSnap < snapIdx {
		t.Fatalf("follower %d failed snapshot/catchup: lastApplied=%d (want >=%d), lastIncludedIndex=%d (want >=%d)",
			followerID, applied, targetCommit, fSnap, snapIdx)
	}

	for i := 0; i < totalWrites; i++ {
		k := fmt.Sprintf("snap-key-%02d", i)
		want := fmt.Sprintf("snap-val-%02d", i)
		if v, found := followerSrv.kv.Get(k); !found || v != want {
			t.Fatalf("follower %d expected %s=%s, got %q (found=%v)", followerID, k, want, v, found)
		}
	}

	// Verify snapshots + WAL survive full cluster restart
	c.stopAll()
	c.startAll()
	l2, _ := c.waitForLeader()
	if v, found := c.mustGet(l2, "snap-key-00"); !found || v != "snap-val-00" {
		t.Fatalf("expected snap-key-00 after restart, got %q (found=%v)", v, found)
	}
	if v, found := c.mustGet(l2, "snap-key-39"); !found || v != "snap-val-39" {
		t.Fatalf("expected snap-key-39 after restart, got %q (found=%v)", v, found)
	}
}

func TestCluster_ClientIdempotencyAcrossRestartAndSnapshot(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	for id := 1; id <= 3; id++ {
		srv := c.nodeServer(id)
		srv.mu.Lock()
		srv.snapshotThreshold = 5
		srv.mu.Unlock()
	}

	l1, _ := c.waitForLeader()
	c1 := kvclient.NewFromClients([]pb.KVStoreClient{c.client(1), c.client(2), c.client(3)}, "client-A")
	c2 := kvclient.NewFromClients([]pb.KVStoreClient{c.client(1), c.client(2), c.client(3)}, "client-B")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	seq1 := c1.NextSeq()
	if err := c1.PutWithSeq(ctx, "k", "from-c1-seq1", seq1); err != nil {
		t.Fatalf("c1 initial Put failed: %v", err)
	}
	if err := c2.Put(ctx, "k", "from-c2"); err != nil {
		t.Fatalf("c2 Put failed: %v", err)
	}
	// Duplicate retry of seq1 must not overwrite "from-c2"
	if err := c1.PutWithSeq(ctx, "k", "from-c1-seq1", seq1); err != nil {
		t.Fatalf("c1 duplicate Put failed: %v", err)
	}
	if v, found, err := c2.Get(ctx, "k"); err != nil || !found || v != "from-c2" {
		t.Fatalf("expected k=from-c2 after duplicate retry, got %q (found=%v, err=%v)", v, found, err)
	}

	// Isolate one follower, drive enough writes to trigger snapshot compaction, then reconnect
	// so the follower restores clientLastSeq via InstallSnapshot as well.
	followerID := (l1 % 3) + 1
	c.isolate(followerID)
	for i := 0; i < 8; i++ {
		if err := c2.Put(ctx, fmt.Sprintf("pad-%d", i), "v"); err != nil {
			t.Fatalf("pad Put failed: %v", err)
		}
	}

	// Wait for leader snapshot
	leaderSrv := c.nodeServer(l1)
	dl := time.Now().Add(3 * time.Second)
	for time.Now().Before(dl) {
		leaderSrv.mu.Lock()
		si := leaderSrv.lastIncludedIndex
		leaderSrv.mu.Unlock()
		if si >= 5 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.reconnect(followerID)

	// Wait for followerID to install the snapshot and verify it received clientLastSeq
	followerSrv := c.nodeServer(followerID)
	dl = time.Now().Add(5 * time.Second)
	for time.Now().Before(dl) {
		followerSrv.mu.Lock()
		fi := followerSrv.lastIncludedIndex
		fSeq := followerSrv.clientLastSeq["client-A"]
		followerSrv.mu.Unlock()
		if fi >= 5 && fSeq >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	followerSrv.mu.Lock()
	if followerSrv.lastIncludedIndex < 5 || followerSrv.clientLastSeq["client-A"] < 1 {
		followerSrv.mu.Unlock()
		t.Fatalf("follower %d did not restore clientLastSeq via InstallSnapshot", followerID)
	}
	followerSrv.mu.Unlock()

	// Full cluster restart so clientLastSeq is tested across both WAL replay and snapshot restore
	c.stopAll()
	c.startAll()
	_, _ = c.waitForLeader()

	c1Restart := kvclient.NewFromClients([]pb.KVStoreClient{c.client(1), c.client(2), c.client(3)}, "client-A")
	if err := c1Restart.PutWithSeq(ctx, "k", "from-c1-seq1", seq1); err != nil {
		t.Fatalf("c1 duplicate Put after restart/snapshot failed: %v", err)
	}
	c2Restart := kvclient.NewFromClients([]pb.KVStoreClient{c.client(1), c.client(2), c.client(3)}, "client-B-2")
	if v, found, err := c2Restart.Get(ctx, "k"); err != nil || !found || v != "from-c2" {
		t.Fatalf("expected k=from-c2 after restart/snapshot duplicate retry, got %q (found=%v, err=%v)", v, found, err)
	}

	// Also verify Delete deduplication
	delSeq := int64(10)
	if err := c1Restart.DeleteWithSeq(ctx, "k", delSeq); err != nil {
		t.Fatalf("c1 Delete failed: %v", err)
	}
	if err := c2Restart.Put(ctx, "k", "restored-by-c2"); err != nil {
		t.Fatalf("c2 Put after delete failed: %v", err)
	}
	if err := c1Restart.DeleteWithSeq(ctx, "k", delSeq); err != nil {
		t.Fatalf("c1 duplicate Delete failed: %v", err)
	}
	if v, found, err := c2Restart.Get(ctx, "k"); err != nil || !found || v != "restored-by-c2" {
		t.Fatalf("expected k=restored-by-c2 after duplicate Delete, got %q (found=%v, err=%v)", v, found, err)
	}
}

func TestCluster_ClientRetriesAcrossLeaderChanges(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	l1, _ := c.waitForLeader()
	// Put node l1 FIRST in client list so client starts on l1 and must fail over when l1 stops
	order := []int{l1, (l1 % 3) + 1, ((l1 + 1) % 3) + 1}
	cli := kvclient.NewFromClients([]pb.KVStoreClient{
		c.client(order[0]),
		c.client(order[1]),
		c.client(order[2]),
	}, "failover-client")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := cli.Put(ctx, "before", "1"); err != nil {
		t.Fatalf("initial Put failed: %v", err)
	}

	// Stop the current leader, then immediately issue Put and Get via the client;
	// the client must retry with backoff and succeed on the newly elected leader.
	c.stopNode(l1)

	if err := cli.Put(ctx, "during-failover", "2"); err != nil {
		t.Fatalf("Put across leader failover failed: %v", err)
	}
	if v, found, err := cli.Get(ctx, "before"); err != nil || !found || v != "1" {
		t.Fatalf("Get before after failover failed: val=%q found=%v err=%v", v, found, err)
	}
	if v, found, err := cli.Get(ctx, "during-failover"); err != nil || !found || v != "2" {
		t.Fatalf("Get during-failover failed: val=%q found=%v err=%v", v, found, err)
	}
}
