package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/raft-kv/pb"
	"github.com/raft-kv/store"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type Role string

const (
	Follower  Role = "Follower"
	Candidate Role = "Candidate"
	Leader    Role = "Leader"

	raftRPCTimeout           = 150 * time.Millisecond
	defaultMaxAppendEntries  = 64
	defaultMaxAppendBytes    = 64 * 1024
	defaultSnapshotThreshold = 500
)

type Command struct {
	Op       string `json:"op"` // "PUT", "DELETE", or "NOOP"
	Key      string `json:"key"`
	Value    string `json:"val,omitempty"`
	ClientId string `json:"clientId,omitempty"`
	SeqNum   int64  `json:"seqNum,omitempty"`
}

type peer struct {
	conn       *grpc.ClientConn
	raftClient pb.RaftServiceClient
	kvClient   pb.KVStoreClient
}

type RaftState struct {
	CurrentTerm int32 `json:"currentTerm"`
	VotedFor    int32 `json:"votedFor"`
}

type server struct {
	pb.UnimplementedKVStoreServer
	pb.UnimplementedRaftServiceServer
	id      int
	port    string
	dataDir string
	kv      *store.KVStore

	mu              sync.Mutex
	peers           map[int]*peer
	role            Role
	currentTerm     int32
	votedFor        int32
	leaderId        int
	lastResetTime   time.Time
	electionTimeout time.Duration

	// Raft State Logs, Snapshots & Commit Pointers
	log               []*pb.LogEntry
	lastIncludedIndex int
	lastIncludedTerm  int32
	commitIndex       int
	lastApplied       int
	commitCond        *sync.Cond
	notifyCh          chan struct{}
	stopCh            chan struct{}
	applyWaiters      map[int]chan int32
	clientLastSeq     map[string]int64

	// WAL & Compaction
	walFile           *os.File
	walOffsets        []int64
	walSize           int64
	snapshotData      []byte
	maxAppendEntries  int
	maxAppendBytes    int
	snapshotThreshold int

	// Leader State
	nextIndex   map[int]int
	matchIndex  map[int]int
	replicating map[int]bool
	needMore    map[int]bool

	metrics *raftMetrics
}

func (s *server) lastLogIndex() int {
	return s.lastIncludedIndex + len(s.log) - 1
}

func (s *server) lastLogTerm() int32 {
	return s.log[len(s.log)-1].Term
}

func (s *server) logEntry(idx int) *pb.LogEntry {
	return s.log[idx-s.lastIncludedIndex]
}

func (s *server) logTerm(idx int) int32 {
	return s.log[idx-s.lastIncludedIndex].Term
}

func (s *server) getMaxAppendEntries() int {
	if s.maxAppendEntries <= 0 {
		return defaultMaxAppendEntries
	}
	return s.maxAppendEntries
}

func (s *server) getMaxAppendBytes() int {
	if s.maxAppendBytes <= 0 {
		return defaultMaxAppendBytes
	}
	return s.maxAppendBytes
}

// broadcast wakes all goroutines waiting on Raft state changes.
// Must be called with s.mu held.
func (s *server) broadcast() {
	if s.notifyCh != nil {
		close(s.notifyCh)
		s.notifyCh = make(chan struct{})
	}
	if s.commitCond != nil {
		s.commitCond.Broadcast()
	}
	s.updateMetrics()
}

func (s *server) forwardPeerClient() (int, pb.KVStoreClient, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.leaderId == -1 {
		return -1, nil, "No active leader in cluster"
	}
	p, exists := s.peers[s.leaderId]
	if !exists {
		return s.leaderId, nil, fmt.Sprintf("Leader %d connection not found", s.leaderId)
	}
	return s.leaderId, p.kvClient, ""
}

func (s *server) proposeAndWait(ctx context.Context, cmd Command) (bool, string, error) {
	if err := ctx.Err(); err != nil {
		return false, err.Error(), status.FromContextError(err).Err()
	}

	cmdBytes, err := json.Marshal(cmd)
	if err != nil {
		return false, "Internal JSON marshal error", nil
	}

	s.mu.Lock()
	if s.role != Leader {
		s.mu.Unlock()
		return false, "Lost leadership before proposing", nil
	}

	proposedTerm := s.currentTerm
	index := s.lastLogIndex() + 1
	entry := &pb.LogEntry{
		Index:   int32(index),
		Term:    proposedTerm,
		Command: string(cmdBytes),
	}
	s.log = append(s.log, entry)
	if err := s.walAppend([]*pb.LogEntry{entry}); err != nil {
		s.log = s.log[:len(s.log)-1]
		s.mu.Unlock()
		return false, fmt.Sprintf("Failed to persist log entry: %v", err), nil
	}
	s.updateMetrics()
	if s.applyWaiters == nil {
		s.applyWaiters = make(map[int]chan int32)
	}
	waitCh := make(chan int32, 1)
	s.applyWaiters[index] = waitCh
	if len(s.peers) == 0 {
		s.updateLeaderCommitIndex()
	}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		if cur, ok := s.applyWaiters[index]; ok && cur == waitCh {
			delete(s.applyWaiters, index)
		}
		s.mu.Unlock()
	}()

	log.Printf("[Node %d] Leader appended %s at log index %d. Key: %q", s.id, cmd.Op, index, cmd.Key)

	// Trigger replication immediately
	s.triggerReplication()

	for {
		select {
		case appliedTerm := <-waitCh:
			if appliedTerm != proposedTerm {
				return false, "Log entry overwritten in a newer term before apply", nil
			}
			return true, "Key successfully replicated and applied", nil
		default:
		}

		s.mu.Lock()
		if s.lastApplied >= index {
			matched := false
			if index >= s.lastIncludedIndex && index <= s.lastLogIndex() {
				matched = s.logTerm(index) == proposedTerm
			} else {
				select {
				case appliedTerm := <-waitCh:
					matched = appliedTerm == proposedTerm
				default:
				}
			}
			s.mu.Unlock()
			if !matched {
				return false, "Log entry overwritten in a newer term before apply", nil
			}
			return true, "Key successfully replicated and applied", nil
		}
		if s.role != Leader || s.currentTerm != proposedTerm {
			s.mu.Unlock()
			return false, "Lost leadership during replication", nil
		}
		if s.notifyCh == nil {
			s.notifyCh = make(chan struct{})
		}
		ch := s.notifyCh
		stopCh := s.stopCh
		s.mu.Unlock()

		select {
		case appliedTerm := <-waitCh:
			if appliedTerm != proposedTerm {
				return false, "Log entry overwritten in a newer term before apply", nil
			}
			return true, "Key successfully replicated and applied", nil
		case <-ch:
		case <-stopCh:
			return false, "Server shutting down", nil
		case <-ctx.Done():
			return false, ctx.Err().Error(), status.FromContextError(ctx.Err()).Err()
		}
	}
}

func (s *server) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	start := time.Now()
	s.mu.Lock()
	isLeader := s.role == Leader
	s.mu.Unlock()

	if !isLeader {
		leaderId, client, msg := s.forwardPeerClient()
		if client == nil {
			s.observeRequest("put", start, false)
			return &pb.PutResponse{Success: false, Message: msg}, nil
		}
		log.Printf("[Node %d] Forwarding Put request to Leader %d", s.id, leaderId)
		resp, err := client.Put(ctx, req)
		s.observeRequest("put", start, err == nil && resp != nil && resp.Success)
		return resp, err
	}

	ok, msg, err := s.proposeAndWait(ctx, Command{
		Op:       "PUT",
		Key:      req.Key,
		Value:    req.Value,
		ClientId: req.ClientId,
		SeqNum:   req.SeqNum,
	})
	if err != nil {
		s.observeRequest("put", start, false)
		return nil, err
	}
	s.observeRequest("put", start, ok)
	return &pb.PutResponse{Success: ok, Message: msg}, nil
}

func (s *server) confirmLeadership(ctx context.Context, term int32) error {
	s.mu.Lock()
	if s.role != Leader || s.currentTerm != term {
		s.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "lost leadership")
	}
	leaderId := s.id
	commitIndex := s.commitIndex
	type peerClient struct {
		id     int
		client pb.RaftServiceClient
	}
	peers := make([]peerClient, 0, len(s.peers))
	for id, p := range s.peers {
		peers = append(peers, peerClient{id: id, client: p.raftClient})
	}
	quorum := (len(s.peers)+1)/2 + 1
	stopCh := s.stopCh
	s.mu.Unlock()

	if quorum <= 1 {
		return nil
	}

	roundCtx, roundCancel := context.WithTimeout(ctx, raftRPCTimeout)
	defer roundCancel()

	type hbResult struct {
		higherTerm int32
		acked      bool
	}
	resCh := make(chan hbResult, len(peers))

	for _, p := range peers {
		if p.client == nil {
			resCh <- hbResult{}
			continue
		}
		go func(pc peerClient) {
			req := &pb.AppendEntriesArgs{
				Term:         term,
				LeaderId:     int32(leaderId),
				PrevLogIndex: 0,
				PrevLogTerm:  0,
				Entries:      nil,
				LeaderCommit: int32(commitIndex),
			}
			reply, err := pc.client.AppendEntries(roundCtx, req)
			if err != nil {
				resCh <- hbResult{}
				return
			}
			if reply.Term > term {
				resCh <- hbResult{higherTerm: reply.Term}
				return
			}
			resCh <- hbResult{acked: reply.Success}
		}(p)
	}

	acks := 1 // self
	responses := 0
	for responses < len(peers) {
		select {
		case res := <-resCh:
			responses++
			if res.higherTerm > term {
				s.mu.Lock()
				if res.higherTerm > s.currentTerm {
					if err := s.stepDown(res.higherTerm); err != nil {
						log.Printf("[Node %d] Failed to persist state on stepDown: %v", leaderId, err)
					}
				}
				s.mu.Unlock()
				return status.Error(codes.FailedPrecondition, "lost leadership: higher term observed")
			}
			if res.acked {
				acks++
				if acks >= quorum {
					return nil
				}
			}
			remaining := len(peers) - responses
			if acks+remaining < quorum {
				return status.Errorf(codes.Unavailable, "failed to confirm leadership quorum (%d/%d)", acks, quorum)
			}
		case <-stopCh:
			return status.Error(codes.Unavailable, "server shutting down")
		case <-roundCtx.Done():
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			return status.Errorf(codes.Unavailable, "leadership confirmation timed out (%d/%d)", acks, quorum)
		}
	}

	return status.Errorf(codes.Unavailable, "failed to confirm leadership quorum (%d/%d)", acks, quorum)
}

func (s *server) readIndex(ctx context.Context) (int, error) {
	s.mu.Lock()
	if s.role != Leader {
		s.mu.Unlock()
		return 0, status.Error(codes.FailedPrecondition, "not leader")
	}
	term := s.currentTerm
	s.mu.Unlock()

	// 1. Wait until at least one entry from the current term is committed.
	var readIdx int
	triggered := false
	for {
		s.mu.Lock()
		if s.role != Leader || s.currentTerm != term {
			s.mu.Unlock()
			return 0, status.Error(codes.FailedPrecondition, "lost leadership while waiting for current-term commit")
		}
		if s.commitIndex > 0 && s.commitIndex >= s.lastIncludedIndex && s.commitIndex <= s.lastLogIndex() && s.logTerm(s.commitIndex) == term {
			// 2. Record commitIndex.
			readIdx = s.commitIndex
			s.mu.Unlock()
			break
		}
		if s.notifyCh == nil {
			s.notifyCh = make(chan struct{})
		}
		ch := s.notifyCh
		stopCh := s.stopCh
		s.mu.Unlock()

		if !triggered {
			triggered = true
			s.triggerReplication()
		}

		select {
		case <-ch:
		case <-stopCh:
			return 0, status.Error(codes.Unavailable, "server shutting down")
		case <-ctx.Done():
			return 0, status.FromContextError(ctx.Err()).Err()
		}
	}

	// 3. Confirm leadership with a majority heartbeat round.
	if err := s.confirmLeadership(ctx, term); err != nil {
		return 0, err
	}

	// 4. Wait until lastApplied >= readIdx.
	for {
		s.mu.Lock()
		if s.role != Leader || s.currentTerm != term {
			s.mu.Unlock()
			return 0, status.Error(codes.FailedPrecondition, "lost leadership while waiting for apply")
		}
		if s.lastApplied >= readIdx {
			s.mu.Unlock()
			return readIdx, nil
		}
		if s.notifyCh == nil {
			s.notifyCh = make(chan struct{})
		}
		ch := s.notifyCh
		stopCh := s.stopCh
		s.mu.Unlock()

		select {
		case <-ch:
		case <-stopCh:
			return 0, status.Error(codes.Unavailable, "server shutting down")
		case <-ctx.Done():
			return 0, status.FromContextError(ctx.Err()).Err()
		}
	}
}

func (s *server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	start := time.Now()
	s.mu.Lock()
	isLeader := s.role == Leader
	s.mu.Unlock()

	if !isLeader {
		leaderId, client, msg := s.forwardPeerClient()
		if client == nil {
			s.observeRequest("get", start, false)
			return nil, status.Errorf(codes.Unavailable, "%s", msg)
		}
		log.Printf("[Node %d] Forwarding Get request to Leader %d", s.id, leaderId)
		resp, err := client.Get(ctx, req)
		s.observeRequest("get", start, err == nil)
		return resp, err
	}

	if _, err := s.readIndex(ctx); err != nil {
		s.observeRequest("get", start, false)
		return nil, err
	}

	log.Printf("[Node %d] Get key: %q", s.id, req.Key)
	val, exists := s.kv.Get(req.Key)
	s.observeRequest("get", start, true)
	if !exists {
		return &pb.GetResponse{
			Value:   "",
			Found:   false,
			Message: "Key not found",
		}, nil
	}
	return &pb.GetResponse{
		Value:   val,
		Found:   true,
		Message: "Key found",
	}, nil
}

func (s *server) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	start := time.Now()
	s.mu.Lock()
	isLeader := s.role == Leader
	s.mu.Unlock()

	if !isLeader {
		leaderId, client, msg := s.forwardPeerClient()
		if client == nil {
			s.observeRequest("delete", start, false)
			return &pb.DeleteResponse{Success: false, Message: msg}, nil
		}
		log.Printf("[Node %d] Forwarding Delete request to Leader %d", s.id, leaderId)
		resp, err := client.Delete(ctx, req)
		s.observeRequest("delete", start, err == nil && resp != nil && resp.Success)
		return resp, err
	}

	ok, msg, err := s.proposeAndWait(ctx, Command{
		Op:       "DELETE",
		Key:      req.Key,
		ClientId: req.ClientId,
		SeqNum:   req.SeqNum,
	})
	if err != nil {
		s.observeRequest("delete", start, false)
		return nil, err
	}
	s.observeRequest("delete", start, ok)
	return &pb.DeleteResponse{Success: ok, Message: msg}, nil
}

// must be called with s.mu held
func (s *server) resetElectionTimeout() {
	s.lastResetTime = time.Now()
	s.electionTimeout = time.Duration(150+rand.Intn(150)) * time.Millisecond
}

// RequestVote RPC handler
func (s *server) RequestVote(ctx context.Context, req *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	log.Printf("[Node %d] Received RequestVote from Candidate %d for Term %d. Local Term: %d, votedFor: %d",
		s.id, req.CandidateId, req.Term, s.currentTerm, s.votedFor)

	if req.Term < s.currentTerm {
		return &pb.RequestVoteReply{
			Term:        s.currentTerm,
			VoteGranted: false,
		}, nil
	}

	oldRole := s.role
	oldTerm := s.currentTerm
	oldVotedFor := s.votedFor
	oldLeaderId := s.leaderId
	dirty := false

	if req.Term > s.currentTerm {
		log.Printf("[Node %d] Stepping down to Follower. Term: %d -> %d", s.id, s.currentTerm, req.Term)
		s.role = Follower
		s.currentTerm = req.Term
		s.votedFor = -1
		s.leaderId = -1
		dirty = true
	}

	lastLogIndex := s.lastLogIndex()
	lastLogTerm := s.lastLogTerm()

	logUpToDate := false
	if req.LastLogTerm > lastLogTerm {
		logUpToDate = true
	} else if req.LastLogTerm == lastLogTerm && req.LastLogIndex >= int32(lastLogIndex) {
		logUpToDate = true
	}

	if (s.votedFor == -1 || s.votedFor == req.CandidateId) && logUpToDate {
		if s.votedFor != req.CandidateId {
			s.votedFor = req.CandidateId
			dirty = true
		}
		if dirty {
			if err := s.persistMeta(); err != nil {
				s.role = oldRole
				s.currentTerm = oldTerm
				s.votedFor = oldVotedFor
				s.leaderId = oldLeaderId
				return nil, status.Errorf(codes.Internal, "failed to persist state: %v", err)
			}
		}
		s.resetElectionTimeout()
		if req.Term > oldTerm {
			s.broadcast()
		}
		log.Printf("[Node %d] Granted vote to Candidate %d for Term %d", s.id, req.CandidateId, req.Term)
		return &pb.RequestVoteReply{
			Term:        s.currentTerm,
			VoteGranted: true,
		}, nil
	}

	if dirty {
		if err := s.persistMeta(); err != nil {
			s.role = oldRole
			s.currentTerm = oldTerm
			s.votedFor = oldVotedFor
			s.leaderId = oldLeaderId
			return nil, status.Errorf(codes.Internal, "failed to persist state: %v", err)
		}
		if oldRole == Leader {
			s.resetElectionTimeout()
		}
		s.broadcast()
	}

	log.Printf("[Node %d] Denied vote to Candidate %d for Term %d. LogUpToDate: %v", s.id, req.CandidateId, req.Term, logUpToDate)
	return &pb.RequestVoteReply{
		Term:        s.currentTerm,
		VoteGranted: false,
	}, nil
}

// AppendEntries RPC handler
func (s *server) AppendEntries(ctx context.Context, req *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if req.Term < s.currentTerm {
		return &pb.AppendEntriesReply{
			Term:    s.currentTerm,
			Success: false,
		}, nil
	}

	oldRole := s.role
	oldTerm := s.currentTerm
	oldVotedFor := s.votedFor
	oldLeaderId := s.leaderId
	termChanged := false

	if req.Term > s.currentTerm {
		log.Printf("[Node %d] Stepping down to Follower. Term: %d -> %d", s.id, s.currentTerm, req.Term)
		s.role = Follower
		s.currentTerm = req.Term
		s.votedFor = -1
		s.leaderId = -1
		termChanged = true
	} else if s.role == Candidate {
		s.role = Follower
	}

	prevLogIndex := int(req.PrevLogIndex)
	entries := req.Entries

	if prevLogIndex < 0 {
		if termChanged {
			if err := s.persistMeta(); err != nil {
				s.role = oldRole
				s.currentTerm = oldTerm
				s.votedFor = oldVotedFor
				s.leaderId = oldLeaderId
				return nil, status.Errorf(codes.Internal, "failed to persist state: %v", err)
			}
		}
		if termChanged || oldRole == Candidate {
			s.broadcast()
		}
		s.leaderId = int(req.LeaderId)
		s.resetElectionTimeout()
		return &pb.AppendEntriesReply{
			Term:          s.currentTerm,
			Success:       false,
			ConflictTerm:  -1,
			ConflictIndex: int32(s.lastIncludedIndex + 1),
		}, nil
	}

	// Handle AppendEntries overlapping with a compacted prefix.
	if prevLogIndex < s.lastIncludedIndex {
		lastNewIndex := prevLogIndex + len(entries)
		if lastNewIndex <= s.lastIncludedIndex {
			if termChanged {
				if err := s.persistMeta(); err != nil {
					s.role = oldRole
					s.currentTerm = oldTerm
					s.votedFor = oldVotedFor
					s.leaderId = oldLeaderId
					return nil, status.Errorf(codes.Internal, "failed to persist state: %v", err)
				}
			}
			s.leaderId = int(req.LeaderId)
			s.resetElectionTimeout()
			if termChanged || oldRole == Candidate {
				s.broadcast()
			}
			return &pb.AppendEntriesReply{
				Term:    s.currentTerm,
				Success: true,
			}, nil
		}
		cut := s.lastIncludedIndex - prevLogIndex
		if entries[cut-1].Term != s.lastIncludedTerm {
			if termChanged {
				if err := s.persistMeta(); err != nil {
					s.role = oldRole
					s.currentTerm = oldTerm
					s.votedFor = oldVotedFor
					s.leaderId = oldLeaderId
					return nil, status.Errorf(codes.Internal, "failed to persist state: %v", err)
				}
			}
			if termChanged || oldRole == Candidate {
				s.broadcast()
			}
			s.leaderId = int(req.LeaderId)
			s.resetElectionTimeout()
			return &pb.AppendEntriesReply{
				Term:          s.currentTerm,
				Success:       false,
				ConflictTerm:  -1,
				ConflictIndex: int32(s.lastIncludedIndex + 1),
			}, nil
		}
		entries = entries[cut:]
		prevLogIndex = s.lastIncludedIndex
	} else {
		if prevLogIndex > s.lastLogIndex() {
			if termChanged {
				if err := s.persistMeta(); err != nil {
					s.role = oldRole
					s.currentTerm = oldTerm
					s.votedFor = oldVotedFor
					s.leaderId = oldLeaderId
					return nil, status.Errorf(codes.Internal, "failed to persist state: %v", err)
				}
			}
			if termChanged || oldRole == Candidate {
				s.broadcast()
			}
			s.leaderId = int(req.LeaderId)
			s.resetElectionTimeout()
			return &pb.AppendEntriesReply{
				Term:          s.currentTerm,
				Success:       false,
				ConflictTerm:  -1,
				ConflictIndex: int32(s.lastLogIndex() + 1),
			}, nil
		}
		if s.logTerm(prevLogIndex) != req.PrevLogTerm {
			if termChanged {
				if err := s.persistMeta(); err != nil {
					s.role = oldRole
					s.currentTerm = oldTerm
					s.votedFor = oldVotedFor
					s.leaderId = oldLeaderId
					return nil, status.Errorf(codes.Internal, "failed to persist state: %v", err)
				}
			}
			if termChanged || oldRole == Candidate {
				s.broadcast()
			}
			s.leaderId = int(req.LeaderId)
			s.resetElectionTimeout()
			conflictTerm := s.logTerm(prevLogIndex)
			conflictIndex := prevLogIndex
			for conflictIndex > s.lastIncludedIndex && s.logTerm(conflictIndex-1) == conflictTerm {
				conflictIndex--
			}
			return &pb.AppendEntriesReply{
				Term:          s.currentTerm,
				Success:       false,
				ConflictTerm:  conflictTerm,
				ConflictIndex: int32(conflictIndex),
			}, nil
		}
	}

	if termChanged {
		if err := s.persistMeta(); err != nil {
			s.role = oldRole
			s.currentTerm = oldTerm
			s.votedFor = oldVotedFor
			s.leaderId = oldLeaderId
			return nil, status.Errorf(codes.Internal, "failed to persist state: %v", err)
		}
	}

	// Append entries / truncate conflicts
	var oldLog []*pb.LogEntry
	logChanged := false
	truncatePos := -1
	var toAppend []*pb.LogEntry
	ensureOldLog := func() {
		if !logChanged {
			oldLog = append([]*pb.LogEntry(nil), s.log...)
			logChanged = true
		}
	}

	for _, entry := range entries {
		idx := int(entry.Index)
		if idx <= s.lastIncludedIndex {
			continue
		}
		pos := idx - s.lastIncludedIndex
		cloned := &pb.LogEntry{Term: entry.Term, Index: entry.Index, Command: entry.Command}
		if pos < len(s.log) {
			if s.log[pos].Term != entry.Term {
				log.Printf("[Node %d] Conflicting entry at index %d. Local Term: %d, Leader Term: %d. Truncating.",
					s.id, idx, s.log[pos].Term, entry.Term)
				ensureOldLog()
				if truncatePos == -1 || pos < truncatePos {
					truncatePos = pos
				}
				s.log = append([]*pb.LogEntry(nil), s.log[:pos]...)
				s.log = append(s.log, cloned)
				toAppend = append(toAppend, cloned)
			}
		} else {
			ensureOldLog()
			s.log = append(s.log, cloned)
			toAppend = append(toAppend, cloned)
		}
	}

	if logChanged {
		var walErr error
		if truncatePos != -1 {
			walErr = s.walTruncateAndAppend(truncatePos, toAppend)
		} else {
			walErr = s.walAppend(toAppend)
		}
		if walErr != nil {
			s.log = oldLog
			return nil, status.Errorf(codes.Internal, "failed to persist log: %v", walErr)
		}
	}

	s.leaderId = int(req.LeaderId)
	s.resetElectionTimeout()
	if termChanged || oldRole == Candidate {
		s.broadcast()
	}

	// Update commitIndex
	if req.LeaderCommit > int32(s.commitIndex) {
		lastNewIndex := prevLogIndex + len(entries)
		if len(entries) == 0 {
			lastNewIndex = prevLogIndex
		}

		newCommitIndex := int(req.LeaderCommit)
		if lastNewIndex < newCommitIndex {
			newCommitIndex = lastNewIndex
		}

		if newCommitIndex > s.commitIndex {
			log.Printf("[Node %d] Follower updated commitIndex from %d to %d", s.id, s.commitIndex, newCommitIndex)
			s.commitIndex = newCommitIndex
			s.broadcast()
		}
	}

	return &pb.AppendEntriesReply{
		Term:    s.currentTerm,
		Success: true,
	}, nil
}

// InstallSnapshot RPC handler
func (s *server) InstallSnapshot(ctx context.Context, req *pb.InstallSnapshotArgs) (*pb.InstallSnapshotReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if req.Term < s.currentTerm {
		return &pb.InstallSnapshotReply{Term: s.currentTerm}, nil
	}

	oldRole := s.role
	oldTerm := s.currentTerm
	oldVotedFor := s.votedFor
	oldLeaderId := s.leaderId
	termChanged := false

	if req.Term > s.currentTerm {
		log.Printf("[Node %d] Stepping down to Follower on InstallSnapshot. Term: %d -> %d", s.id, s.currentTerm, req.Term)
		s.role = Follower
		s.currentTerm = req.Term
		s.votedFor = -1
		s.leaderId = -1
		termChanged = true
	} else if s.role == Candidate {
		s.role = Follower
	}

	if termChanged {
		if err := s.persistMeta(); err != nil {
			s.role = oldRole
			s.currentTerm = oldTerm
			s.votedFor = oldVotedFor
			s.leaderId = oldLeaderId
			return nil, status.Errorf(codes.Internal, "failed to persist meta on InstallSnapshot: %v", err)
		}
	}

	s.leaderId = int(req.LeaderId)
	s.resetElectionTimeout()

	snapIdx := int(req.LastIncludedIndex)
	if snapIdx <= s.lastIncludedIndex || snapIdx <= s.commitIndex {
		if termChanged || oldRole == Candidate {
			s.broadcast()
		}
		return &pb.InstallSnapshotReply{Term: s.currentTerm}, nil
	}

	if err := s.persistSnapshotFile(req.LastIncludedIndex, req.LastIncludedTerm, req.Data); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to persist snapshot: %v", err)
	}

	var newLog []*pb.LogEntry
	anchor := &pb.LogEntry{
		Index:   req.LastIncludedIndex,
		Term:    req.LastIncludedTerm,
		Command: "",
	}
	if snapIdx <= s.lastLogIndex() && s.logTerm(snapIdx) == req.LastIncludedTerm {
		pos := snapIdx - s.lastIncludedIndex
		suffix := append([]*pb.LogEntry(nil), s.log[pos+1:]...)
		newLog = make([]*pb.LogEntry, 0, 1+len(suffix))
		newLog = append(newLog, anchor)
		newLog = append(newLog, suffix...)
	} else {
		newLog = []*pb.LogEntry{anchor}
	}

	oldLog := s.log
	oldIdx := s.lastIncludedIndex
	oldSnapTerm := s.lastIncludedTerm
	oldSnapData := s.snapshotData
	s.log = newLog
	s.lastIncludedIndex = snapIdx
	s.lastIncludedTerm = req.LastIncludedTerm
	s.snapshotData = append([]byte(nil), req.Data...)

	if err := s.walRewriteFromLog(); err != nil {
		s.log = oldLog
		s.lastIncludedIndex = oldIdx
		s.lastIncludedTerm = oldSnapTerm
		s.snapshotData = oldSnapData
		return nil, status.Errorf(codes.Internal, "failed to rewrite wal on InstallSnapshot: %v", err)
	}

	if err := s.restoreSnapshotPayload(req.Data); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to restore snapshot payload: %v", err)
	}

	if s.commitIndex < snapIdx {
		s.commitIndex = snapIdx
	}
	if s.lastApplied < snapIdx {
		s.lastApplied = snapIdx
	}
	s.broadcast()

	log.Printf("[Node %d] Installed snapshot up to index %d (term %d)", s.id, snapIdx, req.LastIncludedTerm)
	return &pb.InstallSnapshotReply{Term: s.currentTerm}, nil
}

// stepDown must be called with lock held
func (s *server) stepDown(newTerm int32) error {
	oldRole := s.role
	oldTerm := s.currentTerm
	oldVotedFor := s.votedFor
	oldLeaderId := s.leaderId

	log.Printf("[Node %d] Stepping down to Follower. Term: %d -> %d", s.id, s.currentTerm, newTerm)
	s.role = Follower
	s.currentTerm = newTerm
	s.votedFor = -1
	s.leaderId = -1
	if newTerm != oldTerm || oldVotedFor != -1 {
		if err := s.persistMeta(); err != nil {
			s.role = oldRole
			s.currentTerm = oldTerm
			s.votedFor = oldVotedFor
			s.leaderId = oldLeaderId
			return err
		}
	}
	if oldRole == Leader {
		s.resetElectionTimeout()
	}
	s.broadcast()
	return nil
}

func (s *server) becomeLeader() {
	if s.role == Leader {
		return
	}
	oldRole := s.role
	oldLeaderId := s.leaderId
	prevLastLogIndex := s.lastLogIndex()

	noopBytes, err := json.Marshal(Command{Op: "NOOP"})
	if err != nil {
		log.Printf("[Node %d] Failed to marshal noop command: %v", s.id, err)
		return
	}
	noopEntry := &pb.LogEntry{
		Index:   int32(prevLastLogIndex + 1),
		Term:    s.currentTerm,
		Command: string(noopBytes),
	}

	s.role = Leader
	s.leaderId = s.id
	s.log = append(s.log, noopEntry)
	if err := s.walAppend([]*pb.LogEntry{noopEntry}); err != nil {
		log.Printf("[Node %d] Failed to persist noop entry on becoming leader: %v", s.id, err)
		s.log = s.log[:len(s.log)-1]
		s.role = oldRole
		s.leaderId = oldLeaderId
		return
	}

	log.Printf("[Node %d] Became Leader for Term %d!", s.id, s.currentTerm)

	// Initialize leader state maps
	s.nextIndex = make(map[int]int)
	s.matchIndex = make(map[int]int)
	s.replicating = make(map[int]bool)
	s.needMore = make(map[int]bool)
	for peerID := range s.peers {
		s.nextIndex[peerID] = prevLastLogIndex + 1
		s.matchIndex[peerID] = 0
	}
	if len(s.peers) == 0 {
		s.updateLeaderCommitIndex()
	}
	s.broadcast()

	go s.heartbeatLoop(s.currentTerm)
}

func (s *server) startElection() {
	oldRole := s.role
	oldTerm := s.currentTerm
	oldVotedFor := s.votedFor
	oldLeaderId := s.leaderId

	s.role = Candidate
	s.currentTerm++
	s.votedFor = int32(s.id)
	s.leaderId = -1
	if err := s.persistMeta(); err != nil {
		log.Printf("[Node %d] Failed to persist state before election: %v", s.id, err)
		s.role = oldRole
		s.currentTerm = oldTerm
		s.votedFor = oldVotedFor
		s.leaderId = oldLeaderId
		return
	}
	s.resetElectionTimeout()
	if s.metrics != nil {
		s.metrics.elections.Inc()
	}
	s.updateMetrics()

	term := s.currentTerm
	candidateId := s.id
	log.Printf("[Node %d] Started election for Term %d", s.id, term)

	lastLogIndex := s.lastLogIndex()
	lastLogTerm := s.lastLogTerm()

	votesReceived := 1
	var voteMu sync.Mutex

	for peerID, p := range s.peers {
		if p.raftClient == nil {
			continue
		}
		go func(pID int, client pb.RaftServiceClient) {
			req := &pb.RequestVoteArgs{
				Term:         term,
				CandidateId:  int32(candidateId),
				LastLogIndex: int32(lastLogIndex),
				LastLogTerm:  lastLogTerm,
			}
			ctx, cancel := context.WithTimeout(context.Background(), raftRPCTimeout)
			defer cancel()
			reply, err := client.RequestVote(ctx, req)
			if err != nil {
				return
			}

			s.mu.Lock()
			defer s.mu.Unlock()

			if reply.Term > s.currentTerm {
				if err := s.stepDown(reply.Term); err != nil {
					log.Printf("[Node %d] Failed to persist state on stepDown: %v", candidateId, err)
				}
				return
			}

			if s.role == Candidate && s.currentTerm == term && reply.VoteGranted {
				voteMu.Lock()
				votesReceived++
				totalVotes := votesReceived
				voteMu.Unlock()

				log.Printf("[Node %d] Received vote from Peer %d, total votes: %d", candidateId, pID, totalVotes)

				quorum := (len(s.peers)+1)/2 + 1
				if totalVotes >= quorum {
					s.becomeLeader()
				}
			}
		}(peerID, p.raftClient)
	}
}

func (s *server) electionLoop() {
	s.mu.Lock()
	s.resetElectionTimeout()
	stopCh := s.stopCh
	s.mu.Unlock()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			s.mu.Lock()
			if s.role != Leader {
				if time.Since(s.lastResetTime) >= s.electionTimeout {
					s.startElection()
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *server) heartbeatLoop(term int32) {
	s.sendHeartbeats(term)

	s.mu.Lock()
	stopCh := s.stopCh
	s.mu.Unlock()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			s.mu.Lock()
			if s.role != Leader || s.currentTerm != term {
				s.mu.Unlock()
				return
			}
			s.mu.Unlock()
			s.sendHeartbeats(term)
		}
	}
}

func (s *server) triggerReplication() {
	s.mu.Lock()
	term := s.currentTerm
	role := s.role
	s.mu.Unlock()
	if role == Leader {
		s.sendHeartbeats(term)
	}
}

func (s *server) sendHeartbeats(term int32) {
	s.mu.Lock()
	if s.role != Leader || s.currentTerm != term {
		s.mu.Unlock()
		return
	}
	if s.replicating == nil {
		s.replicating = make(map[int]bool)
	}
	if s.needMore == nil {
		s.needMore = make(map[int]bool)
	}
	for id, p := range s.peers {
		if p.raftClient == nil {
			continue
		}
		if s.replicating[id] {
			s.needMore[id] = true
			continue
		}
		s.replicating[id] = true
		go s.replicateToPeer(id, term, p.raftClient)
	}
	s.mu.Unlock()
}

func (s *server) replicateToPeer(peerID int, term int32, client pb.RaftServiceClient) {
	conflictRetries := 0
	for {
		s.mu.Lock()
		if s.role != Leader || s.currentTerm != term {
			s.replicating[peerID] = false
			s.mu.Unlock()
			return
		}
		select {
		case <-s.stopCh:
			s.replicating[peerID] = false
			s.mu.Unlock()
			return
		default:
		}

		leaderId := s.id
		commitIndex := s.commitIndex
		s.needMore[peerID] = false

		// If follower needs entries that were already compacted, send InstallSnapshot.
		if s.nextIndex[peerID] <= s.lastIncludedIndex {
			snapIdx := s.lastIncludedIndex
			snapTerm := s.lastIncludedTerm
			snapData := append([]byte(nil), s.snapshotData...)
			s.mu.Unlock()

			req := &pb.InstallSnapshotArgs{
				Term:              term,
				LeaderId:          int32(leaderId),
				LastIncludedIndex: int32(snapIdx),
				LastIncludedTerm:  snapTerm,
				Data:              snapData,
			}
			ctx, cancel := context.WithTimeout(context.Background(), raftRPCTimeout*2)
			reply, err := client.InstallSnapshot(ctx, req)
			cancel()
			if err != nil {
				s.mu.Lock()
				s.replicating[peerID] = false
				s.mu.Unlock()
				return
			}

			s.mu.Lock()
			if reply.Term > s.currentTerm {
				if err := s.stepDown(reply.Term); err != nil {
					log.Printf("[Node %d] Failed to persist state on stepDown: %v", s.id, err)
				}
				s.replicating[peerID] = false
				s.mu.Unlock()
				return
			}
			if s.role != Leader || s.currentTerm != term {
				s.replicating[peerID] = false
				s.mu.Unlock()
				return
			}
			if snapIdx > s.matchIndex[peerID] {
				s.matchIndex[peerID] = snapIdx
				s.updateLeaderCommitIndex()
			}
			if snapIdx+1 > s.nextIndex[peerID] {
				s.nextIndex[peerID] = snapIdx + 1
			}
			s.mu.Unlock()
			conflictRetries = 0
			continue
		}

		prevIndex := s.nextIndex[peerID] - 1
		if prevIndex < s.lastIncludedIndex {
			prevIndex = s.lastIncludedIndex
		}
		if prevIndex > s.lastLogIndex() {
			prevIndex = s.lastLogIndex()
		}
		prevTerm := s.logTerm(prevIndex)

		maxCount := s.getMaxAppendEntries()
		maxBytes := s.getMaxAppendBytes()
		var entries []*pb.LogEntry
		totalBytes := 0
		for idx := prevIndex + 1; idx <= s.lastLogIndex(); idx++ {
			e := s.logEntry(idx)
			entryBytes := len(e.Command) + 16
			if len(entries) > 0 && (len(entries) >= maxCount || totalBytes+entryBytes > maxBytes) {
				break
			}
			entries = append(entries, &pb.LogEntry{
				Term:    e.Term,
				Index:   e.Index,
				Command: e.Command,
			})
			totalBytes += entryBytes
		}
		s.mu.Unlock()

		req := &pb.AppendEntriesArgs{
			Term:         term,
			LeaderId:     int32(leaderId),
			PrevLogIndex: int32(prevIndex),
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: int32(commitIndex),
		}
		ctx, cancel := context.WithTimeout(context.Background(), raftRPCTimeout)
		reply, err := client.AppendEntries(ctx, req)
		cancel()
		if err != nil {
			s.mu.Lock()
			s.replicating[peerID] = false
			s.mu.Unlock()
			return
		}

		s.mu.Lock()
		prevNext := s.nextIndex[peerID]
		s.handleAppendEntriesReply(peerID, term, prevIndex, len(entries), reply)
		if s.role != Leader || s.currentTerm != term {
			s.replicating[peerID] = false
			s.mu.Unlock()
			return
		}
		if reply.Success {
			conflictRetries = 0
			if s.nextIndex[peerID] <= s.lastLogIndex() || s.needMore[peerID] {
				s.mu.Unlock()
				continue
			}
		} else if s.nextIndex[peerID] != prevNext && conflictRetries < 32 {
			conflictRetries++
			s.mu.Unlock()
			continue
		}
		s.replicating[peerID] = false
		s.mu.Unlock()
		return
	}
}

// handleAppendEntriesReply processes a peer's AppendEntriesReply. Must be called with s.mu held.
func (s *server) handleAppendEntriesReply(peerID int, term int32, prevLogIndex, entriesLen int, reply *pb.AppendEntriesReply) {
	if reply.Term > s.currentTerm {
		if err := s.stepDown(reply.Term); err != nil {
			log.Printf("[Node %d] Failed to persist state on stepDown: %v", s.id, err)
		}
		return
	}

	if s.role != Leader || s.currentTerm != term {
		return
	}

	if reply.Success {
		newMatch := prevLogIndex + entriesLen
		if newMatch > s.matchIndex[peerID] {
			s.matchIndex[peerID] = newMatch
			if newMatch+1 > s.nextIndex[peerID] {
				s.nextIndex[peerID] = newMatch + 1
			}
			s.updateLeaderCommitIndex()
			s.updateMetrics()
		} else if newMatch == s.matchIndex[peerID] && newMatch+1 > s.nextIndex[peerID] {
			s.nextIndex[peerID] = newMatch + 1
		}
		return
	}

	if prevLogIndex+1 != s.nextIndex[peerID] || prevLogIndex < s.matchIndex[peerID] {
		return
	}
	if reply.ConflictTerm == -1 {
		s.nextIndex[peerID] = int(reply.ConflictIndex)
	} else {
		lastIndexForTerm := -1
		for idx := s.lastLogIndex(); idx >= s.lastIncludedIndex; idx-- {
			if s.logTerm(idx) == reply.ConflictTerm {
				lastIndexForTerm = idx
				break
			}
		}
		if lastIndexForTerm != -1 {
			s.nextIndex[peerID] = lastIndexForTerm + 1
		} else {
			s.nextIndex[peerID] = int(reply.ConflictIndex)
		}
	}
	if minNext := s.matchIndex[peerID] + 1; s.nextIndex[peerID] < minNext {
		s.nextIndex[peerID] = minNext
	}
	if s.nextIndex[peerID] < 1 {
		s.nextIndex[peerID] = 1
	}
}

// updateLeaderCommitIndex must be called with lock held
func (s *server) updateLeaderCommitIndex() {
	matches := make([]int, 0, len(s.peers)+1)
	matches = append(matches, s.lastLogIndex())
	for _, m := range s.matchIndex {
		matches = append(matches, m)
	}

	sort.Ints(matches)
	quorum := (len(s.peers)+1)/2 + 1
	N := matches[len(matches)-quorum]

	if N > s.commitIndex && N >= s.lastIncludedIndex && s.logTerm(N) == s.currentTerm {
		log.Printf("[Node %d] Leader updated commitIndex from %d to %d", s.id, s.commitIndex, N)
		s.commitIndex = N
		s.broadcast()
	}
}

func (s *server) applyLoop() {
	for {
		s.mu.Lock()
		appliedAny := false
		for s.commitIndex > s.lastApplied {
			s.lastApplied++
			entry := s.logEntry(s.lastApplied)
			s.applyEntry(entry)
			if ch, ok := s.applyWaiters[s.lastApplied]; ok {
				select {
				case ch <- entry.Term:
				default:
				}
				delete(s.applyWaiters, s.lastApplied)
			}
			appliedAny = true
		}
		if s.snapshotThreshold > 0 && s.lastApplied-s.lastIncludedIndex >= s.snapshotThreshold {
			if err := s.takeSnapshot(); err != nil {
				log.Printf("[Node %d] Snapshot compaction failed: %v", s.id, err)
			}
		}
		if appliedAny {
			s.broadcast()
		}
		if s.notifyCh == nil {
			s.notifyCh = make(chan struct{})
		}
		ch := s.notifyCh
		stopCh := s.stopCh
		s.mu.Unlock()

		select {
		case <-ch:
		case <-stopCh:
			return
		}
	}
}

func (s *server) applyEntry(entry *pb.LogEntry) {
	if entry.Command == "" {
		return
	}
	var cmd Command
	if err := json.Unmarshal([]byte(entry.Command), &cmd); err != nil {
		log.Printf("[Node %d] Failed to unmarshal log command at index %d: %v", s.id, entry.Index, err)
		return
	}

	switch cmd.Op {
	case "NOOP":
		return
	case "PUT", "DELETE":
		if cmd.ClientId != "" && cmd.SeqNum > 0 {
			if s.clientLastSeq == nil {
				s.clientLastSeq = make(map[string]int64)
			}
			if lastSeq, ok := s.clientLastSeq[cmd.ClientId]; ok && cmd.SeqNum <= lastSeq {
				log.Printf("[Node %d] Skipping duplicate %s from client %q seq=%d (lastSeq=%d) at index %d",
					s.id, cmd.Op, cmd.ClientId, cmd.SeqNum, lastSeq, entry.Index)
				return
			}
			s.clientLastSeq[cmd.ClientId] = cmd.SeqNum
		}
		if cmd.Op == "PUT" {
			s.kv.Put(cmd.Key, cmd.Value)
			log.Printf("[Node %d] Applied PUT key: %q, value: %q at log index %d", s.id, cmd.Key, cmd.Value, entry.Index)
		} else {
			s.kv.Delete(cmd.Key)
			log.Printf("[Node %d] Applied DELETE key: %q at log index %d", s.id, cmd.Key, entry.Index)
		}
	default:
		log.Printf("[Node %d] Unknown command operation: %q at log index %d", s.id, cmd.Op, entry.Index)
	}
}

func parsePeers(peersStr string) (map[int]string, error) {
	peers := make(map[int]string)
	if peersStr == "" {
		return peers, nil
	}
	parts := strings.Split(peersStr, ",")
	for _, part := range parts {
		subparts := strings.SplitN(part, ":", 2)
		if len(subparts) != 2 {
			return nil, fmt.Errorf("invalid peer format: %s", part)
		}
		id, err := strconv.Atoi(subparts[0])
		if err != nil {
			return nil, fmt.Errorf("invalid peer ID: %s", subparts[0])
		}
		peers[id] = subparts[1]
	}
	return peers, nil
}

func newServer(id int, port, dataDir string) *server {
	srv := &server{
		id:            id,
		port:          port,
		dataDir:       dataDir,
		kv:            store.NewKVStore(),
		peers:         make(map[int]*peer),
		role:          Follower,
		currentTerm:   0,
		votedFor:      -1,
		leaderId:      -1,
		lastResetTime: time.Now(),
		log: []*pb.LogEntry{
			{
				Index:   0,
				Term:    0,
				Command: "",
			},
		},
		commitIndex:       0,
		lastApplied:       0,
		notifyCh:          make(chan struct{}),
		stopCh:            make(chan struct{}),
		applyWaiters:      make(map[int]chan int32),
		clientLastSeq:     make(map[string]int64),
		maxAppendEntries:  defaultMaxAppendEntries,
		maxAppendBytes:    defaultMaxAppendBytes,
		snapshotThreshold: defaultSnapshotThreshold,
		replicating:       make(map[int]bool),
		needMore:          make(map[int]bool),
		metrics:           newRaftMetrics(),
	}
	srv.commitCond = sync.NewCond(&srv.mu)
	srv.updateMetrics()
	return srv
}

func (s *server) connectPeers(peerAddrs map[int]string) error {
	return s.connectPeersWithOptions(peerAddrs, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func (s *server) connectPeersWithOptions(peerAddrs map[int]string, opts ...grpc.DialOption) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for peerID, addr := range peerAddrs {
		log.Printf("[Node %d] Connecting to Peer %d at %s", s.id, peerID, addr)
		conn, err := grpc.NewClient(addr, opts...)
		if err != nil {
			return fmt.Errorf("failed to connect to peer %d at %s: %v", peerID, addr, err)
		}
		s.peers[peerID] = &peer{
			conn:       conn,
			raftClient: pb.NewRaftServiceClient(conn),
			kvClient:   pb.NewKVStoreClient(conn),
		}
	}
	return nil
}

func (s *server) closeConnections() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, p := range s.peers {
		if p.conn != nil {
			log.Printf("[Node %d] Closing connection to peer %d", s.id, id)
			p.conn.Close()
		}
	}
}

func (s *server) stop() {
	s.mu.Lock()
	if s.stopCh != nil {
		select {
		case <-s.stopCh:
		default:
			close(s.stopCh)
		}
	}
	s.broadcast()
	s.closeWAL()
	s.mu.Unlock()
	s.closeConnections()
}

func main() {
	id := flag.Int("id", 1, "Unique node identifier")
	portStr := flag.String("port", "8001", "Port to bind/listen")
	peersStr := flag.String("peers", "", "Comma-separated peer mapping (e.g. 2:localhost:8002,3:localhost:8003)")
	dataDir := flag.String("data-dir", ".", "Directory to store persisted Raft state")
	snapshotThreshold := flag.Int("snapshot-threshold", defaultSnapshotThreshold, "Compact log after this many applied entries (0 disables)")
	metricsAddr := flag.String("metrics-addr", "", "Optional HTTP listen address for Prometheus /metrics (e.g. :9101)")
	flag.Parse()

	bindAddr := *portStr
	if !strings.HasPrefix(bindAddr, ":") {
		bindAddr = ":" + bindAddr
	}

	lis, err := net.Listen("tcp", bindAddr)
	if err != nil {
		log.Fatalf("[Node %d] failed to listen on %s: %v", *id, bindAddr, err)
	}

	srv := newServer(*id, *portStr, *dataDir)
	srv.snapshotThreshold = *snapshotThreshold

	if err := os.MkdirAll(srv.stateDir(), 0755); err != nil {
		log.Fatalf("[Node %d] failed to create data directory %s: %v", *id, srv.stateDir(), err)
	}

	// Restore persisted state from file if it exists
	if err := srv.readPersistedState(); err != nil {
		log.Fatalf("[Node %d] failed to read persisted state: %v", *id, err)
	}

	peerAddrs, err := parsePeers(*peersStr)
	if err != nil {
		log.Fatalf("[Node %d] failed to parse peers: %v", *id, err)
	}

	if err := srv.connectPeers(peerAddrs); err != nil {
		log.Fatalf("[Node %d] failed to connect to peers: %v", *id, err)
	}
	defer srv.closeConnections()

	srv.mu.Lock()
	srv.updateMetrics()
	srv.mu.Unlock()

	if *metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", srv.metricsHandler())
		go func() {
			log.Printf("[Node %d] Prometheus metrics listening on %s/metrics", *id, *metricsAddr)
			if err := http.ListenAndServe(*metricsAddr, mux); err != nil && err != http.ErrServerClosed {
				log.Printf("[Node %d] metrics server stopped: %v", *id, err)
			}
		}()
	}

	go srv.electionLoop()
	go srv.applyLoop()

	s := grpc.NewServer()
	pb.RegisterKVStoreServer(s, srv)
	pb.RegisterRaftServiceServer(s, srv)

	log.Printf("[Node %d] gRPC Server listening on %s...", *id, bindAddr)
	if err := s.Serve(lis); err != nil {
		log.Fatalf("[Node %d] failed to serve: %v", *id, err)
	}
}
