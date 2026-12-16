package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/raft-kv/kvclient"
	"github.com/raft-kv/pb"
)

type kvOp struct {
	Kind  string // "GET", "PUT", "DELETE"
	Key   string
	Value string
}

type kvRes struct {
	Found bool
	Value string
}

type kvModelState struct {
	Present bool
	Value   string
}

var kvPorcupineModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := make(map[string][]porcupine.Operation)
		for _, op := range history {
			k := op.Input.(kvOp).Key
			byKey[k] = append(byKey[k], op)
		}
		parts := make([][]porcupine.Operation, 0, len(byKey))
		for _, ops := range byKey {
			parts = append(parts, ops)
		}
		return parts
	},
	Init: func() interface{} {
		return kvModelState{}
	},
	Step: func(state, input, output interface{}) (bool, interface{}) {
		st := state.(kvModelState)
		in := input.(kvOp)
		out := output.(kvRes)
		switch in.Kind {
		case "GET":
			if out.Found != st.Present {
				return false, st
			}
			if out.Found && out.Value != st.Value {
				return false, st
			}
			return true, st
		case "PUT":
			return true, kvModelState{Present: true, Value: in.Value}
		case "DELETE":
			return true, kvModelState{Present: false, Value: ""}
		default:
			return false, st
		}
	},
	Equal: func(s1, s2 interface{}) bool {
		return s1.(kvModelState) == s2.(kvModelState)
	},
	DescribeOperation: func(input, output interface{}) string {
		in := input.(kvOp)
		out := output.(kvRes)
		switch in.Kind {
		case "GET":
			if out.Found {
				return fmt.Sprintf("Get(%q) -> %q", in.Key, out.Value)
			}
			return fmt.Sprintf("Get(%q) -> <not found>", in.Key)
		case "PUT":
			return fmt.Sprintf("Put(%q, %q)", in.Key, in.Value)
		case "DELETE":
			return fmt.Sprintf("Delete(%q)", in.Key)
		default:
			return "unknown"
		}
	},
}

func TestCluster_CrashRecoveryWithTornWAL(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	l1, _ := c.waitForLeader()
	c.mustPut(l1, "crash-init", "ok")

	// Crash a follower abruptly while the remaining majority keeps committing writes.
	crashedID := (l1 % 3) + 1
	c.stopNode(crashedID)

	for i := 0; i < 15; i++ {
		c.mustPut(l1, fmt.Sprintf("during-crash-%d", i), fmt.Sprintf("v-%d", i))
	}

	// Simulate a torn final WAL record left behind by a mid-write power loss on crashedID.
	walPath := fmt.Sprintf("%s/raft_wal_%d.log", c.dataDirs[crashedID], crashedID)
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open crashed node WAL: %v", err)
	}
	if _, err := f.Write([]byte{0x00, 0x00, 0x00, 0x40, 0x12, 0x34, 0x56}); err != nil {
		t.Fatalf("append torn record: %v", err)
	}
	_ = f.Close()

	// Restart crashed node; it must truncate the torn tail, keep valid history, and catch up.
	c.startNode(crashedID)

	leaderSrv := c.nodeServer(l1)
	leaderSrv.mu.Lock()
	targetCommit := leaderSrv.commitIndex
	leaderSrv.mu.Unlock()

	crashedSrv := c.nodeServer(crashedID)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		crashedSrv.mu.Lock()
		applied := crashedSrv.lastApplied
		crashedSrv.mu.Unlock()
		if applied >= targetCommit {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	crashedSrv.mu.Lock()
	applied := crashedSrv.lastApplied
	crashedSrv.mu.Unlock()
	if applied < targetCommit {
		t.Fatalf("crashed node %d did not catch up after restart: %d < %d", crashedID, applied, targetCommit)
	}

	if v, found := crashedSrv.kv.Get("crash-init"); !found || v != "ok" {
		t.Fatalf("crashed node missing crash-init=ok: %q (found=%v)", v, found)
	}
	for i := 0; i < 15; i++ {
		k := fmt.Sprintf("during-crash-%d", i)
		want := fmt.Sprintf("v-%d", i)
		if v, found := crashedSrv.kv.Get(k); !found || v != want {
			t.Fatalf("crashed node expected %s=%s, got %q (found=%v)", k, want, v, found)
		}
	}
}

func TestCluster_Follower1000EntriesBehind(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	// Disable snapshots so all 1000 entries must replicate via chunked AppendEntries.
	for id := 1; id <= 3; id++ {
		srv := c.nodeServer(id)
		srv.mu.Lock()
		srv.snapshotThreshold = 0
		srv.mu.Unlock()
	}

	l1, _ := c.waitForLeader()
	followerID := (l1 % 3) + 1
	c.isolate(followerID)

	const totalEntries = 1000
	const workers = 20
	const perWorker = totalEntries / workers

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			cli := kvclient.NewFromClients([]pb.KVStoreClient{c.client(l1)}, fmt.Sprintf("bulk-%d", wid))
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			for j := 0; j < perWorker; j++ {
				idx := wid*perWorker + j
				if err := cli.Put(ctx, fmt.Sprintf("k-%04d", idx), fmt.Sprintf("v-%04d", idx)); err != nil {
					errCh <- fmt.Errorf("worker %d put %d: %w", wid, idx, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	c.reconnect(followerID)
	curLeader, _ := c.waitForLeader()
	leaderSrv := c.nodeServer(curLeader)
	leaderSrv.mu.Lock()
	targetCommit := leaderSrv.commitIndex
	leaderSrv.mu.Unlock()

	if targetCommit < totalEntries {
		t.Fatalf("expected at least %d committed entries, got %d", totalEntries, targetCommit)
	}

	followerSrv := c.nodeServer(followerID)
	deadline := time.Now().Add(10 * time.Second)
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
		t.Fatalf("follower %d did not catch up 1000 entries: lastApplied=%d < targetCommit=%d", followerID, applied, targetCommit)
	}

	for i := 0; i < totalEntries; i++ {
		k := fmt.Sprintf("k-%04d", i)
		want := fmt.Sprintf("v-%04d", i)
		if v, found := followerSrv.kv.Get(k); !found || v != want {
			t.Fatalf("follower %d missing or mismatched %s: got %q (found=%v)", followerID, k, v, found)
		}
	}
}

func TestCluster_ChaosLinearizability(t *testing.T) {
	c := newTestCluster(t)
	c.startAll()

	for id := 1; id <= 3; id++ {
		srv := c.nodeServer(id)
		srv.mu.Lock()
		srv.snapshotThreshold = 25
		srv.mu.Unlock()
	}

	_, _ = c.waitForLeader()

	var histMu sync.Mutex
	var history []porcupine.Operation

	stopWorkers := make(chan struct{})
	var workerWg sync.WaitGroup

	const numClients = 4
	keys := []string{"x", "y"}

	// Each client uses dynamic endpoint lookup so restarted nodes remain reachable.
	for cid := 0; cid < numClients; cid++ {
		workerWg.Add(1)
		go func(clientNum int) {
			defer workerWg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(clientNum)*1000))
			clientID := fmt.Sprintf("chaos-%d", clientNum)
			var seq int64

			callOnce := func(nodeID int, op kvOp, seqNum int64) (kvRes, bool) {
				c.mu.Lock()
				n := c.nodes[nodeID]
				c.mu.Unlock()
				if n == nil || n.kvClient == nil {
					return kvRes{}, false
				}
				ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
				defer cancel()
				switch op.Kind {
				case "GET":
					resp, err := n.kvClient.Get(ctx, &pb.GetRequest{Key: op.Key})
					if err != nil {
						return kvRes{}, false
					}
					return kvRes{Found: resp.Found, Value: resp.Value}, true
				case "PUT":
					resp, err := n.kvClient.Put(ctx, &pb.PutRequest{
						Key:      op.Key,
						Value:    op.Value,
						ClientId: clientID,
						SeqNum:   seqNum,
					})
					if err != nil || !resp.Success {
						return kvRes{}, false
					}
					return kvRes{}, true
				case "DELETE":
					resp, err := n.kvClient.Delete(ctx, &pb.DeleteRequest{
						Key:      op.Key,
						ClientId: clientID,
						SeqNum:   seqNum,
					})
					if err != nil || !resp.Success {
						return kvRes{}, false
					}
					return kvRes{}, true
				}
				return kvRes{}, false
			}

			for i := 0; ; i++ {
				select {
				case <-stopWorkers:
					return
				default:
				}

				key := keys[rng.Intn(len(keys))]
				var op kvOp
				var opSeq int64
				roll := rng.Intn(10)
				if roll < 5 {
					seq++
					opSeq = seq
					op = kvOp{Kind: "PUT", Key: key, Value: fmt.Sprintf("c%d-%d", clientNum, i)}
				} else if roll < 9 {
					op = kvOp{Kind: "GET", Key: key}
				} else {
					seq++
					opSeq = seq
					op = kvOp{Kind: "DELETE", Key: key}
				}

				callTime := time.Now().UnixNano()
				var res kvRes
				var ok bool

				// Retry writes across nodes until succeeded or chaos test finishes + heals.
				// Reads that fail during transient partitions are skipped (no value returned).
				for attempt := 0; ; attempt++ {
					nodeID := ((clientNum + attempt) % 3) + 1
					res, ok = callOnce(nodeID, op, opSeq)
					if ok {
						break
					}
					if op.Kind == "GET" {
						break
					}
					// If workers are stopping, cluster is healing so keep retrying this write with same seq until it completes.
					select {
					case <-stopWorkers:
						time.Sleep(25 * time.Millisecond)
					default:
						time.Sleep(20 * time.Millisecond)
					}
					if attempt > 200 {
						t.Errorf("client %s write timed out even after heal", clientID)
						return
					}
				}

				if ok {
					retTime := time.Now().UnixNano()
					if retTime <= callTime {
						retTime = callTime + 1
					}
					histMu.Lock()
					history = append(history, porcupine.Operation{
						ClientId: clientNum,
						Input:    op,
						Call:     callTime,
						Output:   res,
						Return:   retTime,
					})
					histMu.Unlock()
				}
			}
		}(cid)
	}

	// Chaos controller: random partitions & node restarts while keeping overall progress possible.
	chaosRng := rand.New(rand.NewSource(time.Now().UnixNano() + 42))
	chaosEnd := time.Now().Add(1200 * time.Millisecond)
	for time.Now().Before(chaosEnd) {
		target := chaosRng.Intn(3) + 1
		if chaosRng.Intn(2) == 0 {
			c.isolate(target)
			time.Sleep(160 * time.Millisecond)
			c.reconnect(target)
		} else {
			c.stopNode(target)
			time.Sleep(160 * time.Millisecond)
			c.startNode(target)
			srv := c.nodeServer(target)
			srv.mu.Lock()
			srv.snapshotThreshold = 25
			srv.mu.Unlock()
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Heal everything and wait for leader before signaling workers to finish pending writes.
	for id := 1; id <= 3; id++ {
		c.reconnect(id)
	}
	_, _ = c.waitForLeader()
	close(stopWorkers)
	workerWg.Wait()

	histMu.Lock()
	recorded := append([]porcupine.Operation(nil), history...)
	histMu.Unlock()

	if len(recorded) < 10 {
		t.Fatalf("too few operations recorded under chaos: %d", len(recorded))
	}

	res, _ := porcupine.CheckOperationsVerbose(kvPorcupineModel, recorded, 10*time.Second)
	if res != porcupine.Ok {
		t.Fatalf("Porcupine linearizability check failed: result=%v (ops=%d)", res, len(recorded))
	}
}

func BenchmarkClusterThroughputAndLatency(b *testing.B) {
	runBench := func(b *testing.B, mode string) {
		c := newTestCluster(b)
		c.startAll()

		l1, _ := c.waitForLeader()
		cli := kvclient.NewFromClients([]pb.KVStoreClient{
			c.client(l1),
			c.client((l1 % 3) + 1),
			c.client(((l1 + 1) % 3) + 1),
		}, "bench-client")

		ctx := context.Background()
		for i := 0; i < 100; i++ {
			if err := cli.Put(ctx, fmt.Sprintf("k-%d", i), "init"); err != nil {
				b.Fatalf("warmup Put failed: %v", err)
			}
		}

		latencies := make([]time.Duration, 0, b.N)
		b.ResetTimer()
		startTotal := time.Now()

		for i := 0; i < b.N; i++ {
			opStart := time.Now()
			switch mode {
			case "Put":
				if err := cli.Put(ctx, fmt.Sprintf("k-%d", i%100), "val"); err != nil {
					b.Fatalf("bench Put failed: %v", err)
				}
			case "Get":
				if _, _, err := cli.Get(ctx, fmt.Sprintf("k-%d", i%100)); err != nil {
					b.Fatalf("bench Get failed: %v", err)
				}
			default:
				if i%2 == 0 {
					if err := cli.Put(ctx, fmt.Sprintf("k-%d", i%100), "val"); err != nil {
						b.Fatalf("bench Put failed: %v", err)
					}
				} else {
					if _, _, err := cli.Get(ctx, fmt.Sprintf("k-%d", i%100)); err != nil {
						b.Fatalf("bench Get failed: %v", err)
					}
				}
			}
			latencies = append(latencies, time.Since(opStart))
		}

		elapsed := time.Since(startTotal)
		b.StopTimer()

		if len(latencies) > 0 {
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			p50 := latencies[len(latencies)*50/100]
			p99Idx := len(latencies) * 99 / 100
			if p99Idx >= len(latencies) {
				p99Idx = len(latencies) - 1
			}
			p99 := latencies[p99Idx]
			opsPerSec := float64(b.N) / elapsed.Seconds()

			b.ReportMetric(opsPerSec, "ops/s")
			b.ReportMetric(float64(p50.Microseconds())/1000.0, "p50_ms")
			b.ReportMetric(float64(p99.Microseconds())/1000.0, "p99_ms")
		}
	}

	b.Run("Put", func(b *testing.B) { runBench(b, "Put") })
	b.Run("Get", func(b *testing.B) { runBench(b, "Get") })
	b.Run("Mixed50_50", func(b *testing.B) { runBench(b, "Mixed50_50") })
}
