package kvclient

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/raft-kv/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type serializingCheckKVClient struct {
	inFlight atomic.Int32
	maxSeen  atomic.Int32

	mu       sync.Mutex
	attempts int
	seqs     []int64
}

func (m *serializingCheckKVClient) Get(ctx context.Context, req *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	return &pb.GetResponse{Found: false}, nil
}

func (m *serializingCheckKVClient) recordEnter() {
	cur := m.inFlight.Add(1)
	for {
		prev := m.maxSeen.Load()
		if cur <= prev || m.maxSeen.CompareAndSwap(prev, cur) {
			break
		}
	}
}

func (m *serializingCheckKVClient) Put(ctx context.Context, req *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	m.recordEnter()
	defer m.inFlight.Add(-1)

	time.Sleep(5 * time.Millisecond)

	m.mu.Lock()
	m.attempts++
	attempt := m.attempts
	// Fail every 3rd attempt to force retries while another goroutine may be waiting on writeMu.
	if attempt%3 == 1 {
		m.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "transient leader failover")
	}
	m.seqs = append(m.seqs, req.SeqNum)
	m.mu.Unlock()

	return &pb.PutResponse{Success: true, Message: "ok"}, nil
}

func (m *serializingCheckKVClient) Delete(ctx context.Context, req *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	m.recordEnter()
	defer m.inFlight.Add(-1)

	time.Sleep(5 * time.Millisecond)

	m.mu.Lock()
	m.attempts++
	attempt := m.attempts
	if attempt%3 == 1 {
		m.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "transient leader failover")
	}
	m.seqs = append(m.seqs, req.SeqNum)
	m.mu.Unlock()

	return &pb.DeleteResponse{Success: true, Message: "ok"}, nil
}

func TestClient_ConcurrentWritesSerializedAcrossRetries(t *testing.T) {
	mock := &serializingCheckKVClient{}
	cli := NewFromClients([]pb.KVStoreClient{mock}, "concurrent-test")

	const goroutines = 8
	const opsPerGoroutine = 4

	var wg sync.WaitGroup
	errCh := make(chan error, goroutines*opsPerGoroutine)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < opsPerGoroutine; i++ {
				if i%2 == 0 {
					if err := cli.Put(ctx, "k", "v"); err != nil {
						errCh <- err
						return
					}
				} else {
					if err := cli.Delete(ctx, "k"); err != nil {
						errCh <- err
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent write failed: %v", err)
	}

	if maxInFlight := mock.maxSeen.Load(); maxInFlight != 1 {
		t.Fatalf("expected at most 1 write in flight per Client, observed %d", maxInFlight)
	}

	mock.mu.Lock()
	defer mock.mu.Unlock()
	if len(mock.seqs) != goroutines*opsPerGoroutine {
		t.Fatalf("expected %d completed writes, got %d", goroutines*opsPerGoroutine, len(mock.seqs))
	}
	for i, seq := range mock.seqs {
		want := int64(i + 1)
		if seq != want {
			t.Fatalf("expected strictly sequential seq=%d at position %d, got %d", want, i, seq)
		}
	}
}
