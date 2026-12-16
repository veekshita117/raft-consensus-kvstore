package kvclient

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/raft-kv/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	defaultAttemptTimeout = 1500 * time.Millisecond
	initialBackoff        = 20 * time.Millisecond
	maxBackoff            = 300 * time.Millisecond
)

// Client is a Raft KV client that tags writes with a unique client ID and
// monotonic sequence number, and retries across cluster nodes on leader changes.
//
// Concurrency rule: only one write (Put, PutWithSeq, Delete, DeleteWithSeq) may be
// in flight per Client at a time. Client enforces this by holding writeMu across
// sequence-number allocation and the full retry loop so retried writes cannot
// be overtaken and silently deduplicated by higher-sequence writes on the server.
// Concurrent Gets do not acquire writeMu and may run alongside writes.
type Client struct {
	id      string
	seq     atomic.Int64
	conns   []*grpc.ClientConn
	clients []pb.KVStoreClient

	writeMu   sync.Mutex
	mu        sync.Mutex
	leaderIdx int
}

// New connects to the given cluster node addresses and returns a retrying Client.
func New(addrs []string, clientID string) (*Client, error) {
	if len(addrs) == 0 {
		return nil, errors.New("at least one server address is required")
	}
	conns := make([]*grpc.ClientConn, 0, len(addrs))
	clients := make([]pb.KVStoreClient, 0, len(addrs))
	for _, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			for _, c := range conns {
				_ = c.Close()
			}
			return nil, fmt.Errorf("connect to %s: %w", addr, err)
		}
		conns = append(conns, conn)
		clients = append(clients, pb.NewKVStoreClient(conn))
	}
	c := NewFromClients(clients, clientID)
	c.conns = conns
	return c, nil
}

// NewFromClients wraps existing pb.KVStoreClient stubs (useful for in-process testing).
func NewFromClients(clients []pb.KVStoreClient, clientID string) *Client {
	if clientID == "" {
		clientID = fmt.Sprintf("client-%d-%08x", time.Now().UnixNano(), rand.Uint32())
	}
	return &Client{
		id:      clientID,
		clients: clients,
	}
}

// ID returns the client's unique identifier.
func (c *Client) ID() string {
	return c.id
}

// Close closes any gRPC connections owned by this Client.
func (c *Client) Close() error {
	var firstErr error
	for _, conn := range c.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// NextSeq allocates the next monotonic sequence number for a write operation.
func (c *Client) NextSeq() int64 {
	return c.seq.Add(1)
}

func (c *Client) currentStartIdx() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leaderIdx
}

func (c *Client) setLeaderIdx(idx int) {
	c.mu.Lock()
	c.leaderIdx = idx
	c.mu.Unlock()
}

func (c *Client) retry(ctx context.Context, fn func(attemptCtx context.Context, cli pb.KVStoreClient) (bool, error)) error {
	if len(c.clients) == 0 {
		return errors.New("no clients configured")
	}

	backoff := initialBackoff
	startIdx := c.currentStartIdx()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		for offset := 0; offset < len(c.clients); offset++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			idx := (startIdx + offset) % len(c.clients)

			attemptCtx, cancel := context.WithTimeout(ctx, defaultAttemptTimeout)
			done, err := fn(attemptCtx, c.clients[idx])
			cancel()

			if done && err == nil {
				c.setLeaderIdx(idx)
				return nil
			}
		}

		startIdx = (startIdx + 1) % len(c.clients)
		c.setLeaderIdx(startIdx)

		jitter := time.Duration(rand.Int63n(int64(backoff/2 + 1)))
		sleepDur := backoff + jitter
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// Put writes key=value with automatic retries across leader changes and sequence-number deduplication.
// Only one write is allowed in flight per Client at a time (serialized by writeMu across retries).
func (c *Client) Put(ctx context.Context, key, value string) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	seq := c.NextSeq()
	return c.putWithSeqLocked(ctx, key, value, seq)
}

// PutWithSeq sends Put using an explicit sequence number (for duplicate-request testing).
// Serialized by writeMu so only one write is in flight per Client at a time.
func (c *Client) PutWithSeq(ctx context.Context, key, value string, seq int64) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.putWithSeqLocked(ctx, key, value, seq)
}

func (c *Client) putWithSeqLocked(ctx context.Context, key, value string, seq int64) error {
	return c.retry(ctx, func(attemptCtx context.Context, cli pb.KVStoreClient) (bool, error) {
		resp, err := cli.Put(attemptCtx, &pb.PutRequest{
			Key:      key,
			Value:    value,
			ClientId: c.id,
			SeqNum:   seq,
		})
		if err != nil {
			return false, err
		}
		if !resp.Success {
			return false, errors.New(resp.Message)
		}
		return true, nil
	})
}

// Delete removes key with automatic retries across leader changes and sequence-number deduplication.
// Only one write is allowed in flight per Client at a time (serialized by writeMu across retries).
func (c *Client) Delete(ctx context.Context, key string) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	seq := c.NextSeq()
	return c.deleteWithSeqLocked(ctx, key, seq)
}

// DeleteWithSeq sends Delete using an explicit sequence number (for duplicate-request testing).
// Serialized by writeMu so only one write is in flight per Client at a time.
func (c *Client) DeleteWithSeq(ctx context.Context, key string, seq int64) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.deleteWithSeqLocked(ctx, key, seq)
}

func (c *Client) deleteWithSeqLocked(ctx context.Context, key string, seq int64) error {
	return c.retry(ctx, func(attemptCtx context.Context, cli pb.KVStoreClient) (bool, error) {
		resp, err := cli.Delete(attemptCtx, &pb.DeleteRequest{
			Key:      key,
			ClientId: c.id,
			SeqNum:   seq,
		})
		if err != nil {
			return false, err
		}
		if !resp.Success {
			return false, errors.New(resp.Message)
		}
		return true, nil
	})
}

// Get performs a linearizable read with retries across leader changes.
func (c *Client) Get(ctx context.Context, key string) (string, bool, error) {
	var val string
	var found bool
	err := c.retry(ctx, func(attemptCtx context.Context, cli pb.KVStoreClient) (bool, error) {
		resp, err := cli.Get(attemptCtx, &pb.GetRequest{Key: key})
		if err != nil {
			return false, err
		}
		val = resp.Value
		found = resp.Found
		return true, nil
	})
	return val, found, err
}
