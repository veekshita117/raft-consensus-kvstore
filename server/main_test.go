package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/raft-kv/pb"
	"github.com/raft-kv/store"
)

func TestParsePeers(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected map[int]string
		wantErr  bool
	}{
		{
			name:     "Empty input",
			input:    "",
			expected: map[int]string{},
			wantErr:  false,
		},
		{
			name:     "Single peer",
			input:    "2:localhost:8002",
			expected: map[int]string{2: "localhost:8002"},
			wantErr:  false,
		},
		{
			name:     "Multiple peers",
			input:    "2:localhost:8002,3:localhost:8003",
			expected: map[int]string{2: "localhost:8002", 3: "localhost:8003"},
			wantErr:  false,
		},
		{
			name:     "Invalid peer ID format",
			input:    "abc:localhost:8002",
			expected: nil,
			wantErr:  true,
		},
		{
			name:     "Invalid structure format",
			input:    "2-localhost:8002",
			expected: nil,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parsePeers(tt.input)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parsePeers() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && !reflect.DeepEqual(got, tt.expected) {
				t.Errorf("parsePeers() = %v, expected %v", got, tt.expected)
			}
		})
	}
}

func TestRaftPersistenceAndTimeout(t *testing.T) {
	dataDir := t.TempDir()
	s := &server{
		id:          99,
		dataDir:     dataDir,
		currentTerm: 5,
		votedFor:    2,
		log: []*pb.LogEntry{
			{Index: 0, Term: 0, Command: ""},
			{Index: 1, Term: 5, Command: `{"op":"PUT","key":"k1","val":"v1"}`},
		},
	}

	if err := s.persistState(); err != nil {
		t.Fatalf("persistState failed: %v", err)
	}

	// Create new server to restore state
	s2 := &server{
		id:          99,
		dataDir:     dataDir,
		currentTerm: 0,
		votedFor:    -1,
		log:         []*pb.LogEntry{{Index: 0, Term: 0, Command: ""}},
	}
	if err := s2.readPersistedState(); err != nil {
		t.Fatalf("readPersistedState failed: %v", err)
	}

	if s2.currentTerm != 5 {
		t.Errorf("Expected currentTerm 5, got %d", s2.currentTerm)
	}
	if s2.votedFor != 2 {
		t.Errorf("Expected votedFor 2, got %d", s2.votedFor)
	}
	if len(s2.log) != 2 || s2.log[1].Term != 5 || s2.log[1].Command != `{"op":"PUT","key":"k1","val":"v1"}` {
		t.Errorf("Expected restored log of len 2, got %+v", s2.log)
	}

	// Corrupt state file must return an error on readPersistedState
	corruptDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(corruptDir, "raft_state_99.json"), []byte("{not-json"), 0644); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}
	sCorrupt := &server{id: 99, dataDir: corruptDir}
	if err := sCorrupt.readPersistedState(); err == nil {
		t.Errorf("Expected error reading corrupt persisted state, got nil")
	}

	// Test election loop timeout randomization
	s.resetElectionTimeout()
	if s.electionTimeout < 150*time.Millisecond || s.electionTimeout > 300*time.Millisecond {
		t.Errorf("Expected electionTimeout between 150ms and 300ms, got %v", s.electionTimeout)
	}
}

func TestRaftQuorumAndCommitMatching(t *testing.T) {
	s := &server{
		id: 1,
		peers: map[int]*peer{
			2: {},
			3: {},
		},
		log: []*pb.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1},
			{Index: 2, Term: 1},
			{Index: 3, Term: 2},
		},
		currentTerm: 2,
		commitIndex: 0,
		matchIndex: map[int]int{
			2: 2,
			3: 3,
		},
	}
	s.commitCond = sync.NewCond(&s.mu)

	// Quorum for 3 nodes (leader + 2 peers) is 2.
	// Matches: leader log index (3), peer 2 (2), peer 3 (3).
	// Sorted: [2, 3, 3].
	// quorum := (len(peers) + 1)/2 + 1 = 2.
	// len(matches) - quorum = 3 - 2 = 1.
	// matches[1] = 3.
	// Since s.log[3].Term == s.currentTerm (2), commitIndex should update to 3.
	s.updateLeaderCommitIndex()

	if s.commitIndex != 3 {
		t.Errorf("Expected commitIndex to update to 3, got %d", s.commitIndex)
	}
}

func TestSafeWritesWaitForApplyTermCheckAndCancel(t *testing.T) {
	newSingleNode := func() *server {
		s := &server{
			id:          1,
			dataDir:     t.TempDir(),
			kv:          store.NewKVStore(),
			peers:       make(map[int]*peer),
			role:        Leader,
			currentTerm: 2,
			votedFor:    1,
			leaderId:    1,
			log:         []*pb.LogEntry{{Index: 0, Term: 0}},
			notifyCh:    make(chan struct{}),
			stopCh:      make(chan struct{}),
		}
		s.commitCond = sync.NewCond(&s.mu)
		return s
	}

	// 1. Put returns only after entry is applied (commitIndex alone is insufficient)
	s := newSingleNode()
	defer s.stop()
	s.peers[2] = &peer{} // prevent auto-commit by 1-node shortcut
	s.nextIndex = map[int]int{2: 1}
	s.matchIndex = map[int]int{2: 0}

	done := make(chan *pb.PutResponse, 1)
	go func() {
		resp, err := s.Put(context.Background(), &pb.PutRequest{Key: "k", Value: "v"})
		if err != nil {
			t.Errorf("Put returned unexpected error: %v", err)
			return
		}
		done <- resp
	}()

	// Wait until log entry is appended
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.Lock()
		n := len(s.log)
		s.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for log append")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Advance commitIndex only (not lastApplied): Put must still block
	s.mu.Lock()
	s.commitIndex = 1
	s.broadcast()
	s.mu.Unlock()

	select {
	case resp := <-done:
		t.Fatalf("Put returned before entry was applied: %+v", resp)
	case <-time.After(40 * time.Millisecond):
	}

	// Now apply the entry and advance lastApplied: Put must succeed and KV must have value
	s.mu.Lock()
	s.lastApplied = 1
	s.applyEntry(s.log[1])
	s.broadcast()
	s.mu.Unlock()

	select {
	case resp := <-done:
		if !resp.Success {
			t.Fatalf("expected Put success, got %+v", resp)
		}
	case <-time.After(time.Second):
		t.Fatal("Put did not return after apply")
	}
	if val, ok := s.kv.Get("k"); !ok || val != "v" {
		t.Fatalf("expected kv[k]=v, got %q (ok=%v)", val, ok)
	}

	// 2. If entry at proposed index is overwritten in a newer term before apply, return failure
	s2 := newSingleNode()
	defer s2.stop()
	s2.peers[2] = &peer{}
	s2.nextIndex = map[int]int{2: 1}
	s2.matchIndex = map[int]int{2: 0}

	done2 := make(chan *pb.DeleteResponse, 1)
	go func() {
		resp, err := s2.Delete(context.Background(), &pb.DeleteRequest{Key: "k"})
		if err != nil {
			t.Errorf("Delete returned unexpected error: %v", err)
			return
		}
		done2 <- resp
	}()

	deadline = time.Now().Add(time.Second)
	for {
		s2.mu.Lock()
		n := len(s2.log)
		s2.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for Delete log append")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Overwrite log[1] with a different term and apply it
	s2.mu.Lock()
	s2.log[1] = &pb.LogEntry{Index: 1, Term: 3, Command: `{"op":"PUT","key":"other","val":"x"}`}
	s2.commitIndex = 1
	s2.lastApplied = 1
	s2.broadcast()
	s2.mu.Unlock()

	select {
	case resp := <-done2:
		if resp.Success {
			t.Fatalf("expected Delete failure when term mismatched, got success")
		}
	case <-time.After(time.Second):
		t.Fatal("Delete did not return after term mismatch")
	}

	// 3. Context cancellation / deadline is honoured promptly
	s3 := newSingleNode()
	defer s3.stop()
	s3.peers[2] = &peer{}
	s3.nextIndex = map[int]int{2: 1}
	s3.matchIndex = map[int]int{2: 0}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := s3.Put(ctx, &pb.PutRequest{Key: "k", Value: "v"})
	if err == nil {
		t.Fatalf("expected context deadline error, got nil")
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("Put took too long after ctx deadline: %v", time.Since(start))
	}
}

func TestLeaderNoopAndPartitionedGetError(t *testing.T) {
	s := &server{
		id:          1,
		dataDir:     t.TempDir(),
		kv:          store.NewKVStore(),
		peers:       map[int]*peer{2: {}, 3: {}},
		role:        Candidate,
		currentTerm: 1,
		votedFor:    1,
		leaderId:    -1,
		log:         []*pb.LogEntry{{Index: 0, Term: 0}},
		notifyCh:    make(chan struct{}),
		stopCh:      make(chan struct{}),
	}
	s.commitCond = sync.NewCond(&s.mu)
	defer close(s.stopCh)

	s.mu.Lock()
	s.becomeLeader()
	logLen := len(s.log)
	noopEntry := s.log[1]
	s.mu.Unlock()

	if logLen != 2 {
		t.Fatalf("expected noop entry appended on becomeLeader, log len=%d", logLen)
	}
	if noopEntry.Term != 1 {
		t.Fatalf("expected noop entry term 1, got %d", noopEntry.Term)
	}

	// applyEntry must ignore the noop without modifying KVStore
	s.applyEntry(noopEntry)

	// Simulate committed entry in current term on a partitioned leader (peers unreachable)
	s.kv.Put("staleKey", "staleValue")
	s.mu.Lock()
	s.commitIndex = 1
	s.lastApplied = 1
	s.broadcast()
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := s.Get(ctx, &pb.GetRequest{Key: "staleKey"})
	if err == nil {
		t.Fatalf("expected partitioned leader Get to return error, got resp=%+v", resp)
	}
}

func TestStaleAppendEntriesRepliesDoNotRegressMatchIndex(t *testing.T) {
	// Verify that matchIndex/nextIndex never move backwards on out-of-order replies.
	s := &server{
		id:          1,
		dataDir:     t.TempDir(),
		kv:          store.NewKVStore(),
		peers:       map[int]*peer{2: {}, 3: {}},
		role:        Leader,
		currentTerm: 2,
		votedFor:    1,
		leaderId:    1,
		log: []*pb.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 2},
			{Index: 2, Term: 2},
			{Index: 3, Term: 2},
		},
		nextIndex:  map[int]int{2: 4, 3: 4},
		matchIndex: map[int]int{2: 3, 3: 3},
		notifyCh:   make(chan struct{}),
		stopCh:     make(chan struct{}),
	}
	s.commitCond = sync.NewCond(&s.mu)

	// Call handleAppendEntriesReply with a stale success reply (prevLogIndex=0, entriesLen=1 -> match=1 < 3)
	// and a stale failure reply (prevLogIndex=1 < matchIndex=3), plus a reply from an older term.
	s.mu.Lock()
	s.handleAppendEntriesReply(2, 2, 0, 1, &pb.AppendEntriesReply{Term: 2, Success: true})
	s.handleAppendEntriesReply(2, 2, 1, 0, &pb.AppendEntriesReply{Term: 2, Success: false, ConflictTerm: -1, ConflictIndex: 1})
	s.handleAppendEntriesReply(2, 1, 0, 1, &pb.AppendEntriesReply{Term: 1, Success: true})
	if s.matchIndex[2] != 3 || s.nextIndex[2] != 4 {
		s.mu.Unlock()
		t.Fatalf("matchIndex/nextIndex regressed: match=%d, next=%d", s.matchIndex[2], s.nextIndex[2])
	}
	s.mu.Unlock()
}

func TestElectionTimerResetRules(t *testing.T) {
	initialReset := time.Now().Add(-time.Hour)
	newNode := func() *server {
		s := newServer(1, "8001", t.TempDir())
		s.lastResetTime = initialReset
		return s
	}

	// 1. Denying a vote (even for a higher term) must NOT reset election timer.
	s1 := newNode()
	s1.log = append(s1.log, &pb.LogEntry{Index: 1, Term: 5, Command: ""})
	reply, err := s1.RequestVote(context.Background(), &pb.RequestVoteArgs{
		Term:         6,
		CandidateId:  2,
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if err != nil || reply.VoteGranted {
		t.Fatalf("expected vote denied, got reply=%+v err=%v", reply, err)
	}
	if !s1.lastResetTime.Equal(initialReset) {
		t.Fatalf("denying vote unexpectedly reset election timer")
	}

	// 2. stepDown must NOT reset election timer.
	s2 := newNode()
	s2.mu.Lock()
	if err := s2.stepDown(3); err != nil {
		t.Fatalf("stepDown failed: %v", err)
	}
	s2.mu.Unlock()
	if !s2.lastResetTime.Equal(initialReset) {
		t.Fatalf("stepDown unexpectedly reset election timer")
	}

	// 3. Granting a vote MUST reset election timer.
	s3 := newNode()
	reply, err = s3.RequestVote(context.Background(), &pb.RequestVoteArgs{
		Term:         1,
		CandidateId:  2,
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if err != nil || !reply.VoteGranted {
		t.Fatalf("expected vote granted, got reply=%+v err=%v", reply, err)
	}
	if !s3.lastResetTime.After(initialReset) {
		t.Fatalf("granting vote did not reset election timer")
	}

	// 4. Hearing from current leader via AppendEntries MUST reset election timer.
	s4 := newNode()
	aeReply, err := s4.AppendEntries(context.Background(), &pb.AppendEntriesArgs{
		Term:         1,
		LeaderId:     2,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
	})
	if err != nil || !aeReply.Success {
		t.Fatalf("expected AppendEntries success, got reply=%+v err=%v", aeReply, err)
	}
	if !s4.lastResetTime.After(initialReset) {
		t.Fatalf("AppendEntries from current leader did not reset election timer")
	}

	// 5. Starting an election MUST reset election timer.
	s5 := newNode()
	s5.mu.Lock()
	s5.startElection()
	s5.mu.Unlock()
	if !s5.lastResetTime.After(initialReset) {
		t.Fatalf("startElection did not reset election timer")
	}

	// 6. When a Leader steps down, its election timer MUST reset.
	s6 := newNode()
	defer s6.stop()
	s6.role = Leader
	s6.currentTerm = 2
	s6.mu.Lock()
	if err := s6.stepDown(3); err != nil {
		t.Fatalf("leader stepDown failed: %v", err)
	}
	s6.mu.Unlock()
	if !s6.lastResetTime.After(initialReset) {
		t.Fatalf("leader stepDown did not reset election timer")
	}

	// 7. When a Leader steps down on a higher-term RequestVote denial, its election timer MUST reset.
	s7 := newNode()
	defer s7.stop()
	s7.role = Leader
	s7.currentTerm = 5
	s7.log = append(s7.log, &pb.LogEntry{Index: 1, Term: 5, Command: ""})
	reply, err = s7.RequestVote(context.Background(), &pb.RequestVoteArgs{
		Term:         6,
		CandidateId:  2,
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if err != nil || reply.VoteGranted {
		t.Fatalf("expected vote denied by leader with newer log, got reply=%+v err=%v", reply, err)
	}
	if !s7.lastResetTime.After(initialReset) {
		t.Fatalf("leader stepping down on higher-term RequestVote did not reset election timer")
	}
}

func TestWALTornTailRecoveryAndMidFileCorruption(t *testing.T) {
	dir := t.TempDir()
	s := newServer(7, "8007", dir)
	e1 := &pb.LogEntry{Index: 1, Term: 1, Command: `{"op":"PUT","key":"k1","val":"v1"}`}
	e2 := &pb.LogEntry{Index: 2, Term: 1, Command: `{"op":"PUT","key":"k2","val":"v2"}`}
	s.mu.Lock()
	s.log = append(s.log, e1, e2)
	if err := s.walAppend([]*pb.LogEntry{e1, e2}); err != nil {
		t.Fatalf("walAppend failed: %v", err)
	}
	s.closeWAL()
	s.mu.Unlock()

	// Append a torn final record (partial bytes at tail)
	walPath := s.walFilePath()
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open wal for torn append: %v", err)
	}
	if _, err := f.Write([]byte{0x00, 0x00, 0x00, 0x20, 0xde, 0xad}); err != nil {
		t.Fatalf("write torn tail: %v", err)
	}
	_ = f.Close()

	s2 := newServer(7, "8007", dir)
	if err := s2.readPersistedState(); err != nil {
		t.Fatalf("expected torn tail to recover cleanly, got err: %v", err)
	}
	defer s2.stop()
	if s2.lastLogIndex() != 2 || s2.logEntry(2).Command != e2.Command {
		t.Fatalf("unexpected log after torn tail recovery: %+v", s2.log)
	}

	// Corrupting a non-final record (index 1) must fail startup with an error
	s2.closeWAL()
	raw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	raw[10] ^= 0xff // flip bit inside first record
	if err := os.WriteFile(walPath, raw, 0644); err != nil {
		t.Fatalf("write corrupted wal: %v", err)
	}

	s3 := newServer(7, "8007", dir)
	if err := s3.readPersistedState(); err == nil {
		s3.stop()
		t.Fatalf("expected error for mid-WAL corruption, got nil")
	}
}

func TestWALConflictTruncationAndPersistence(t *testing.T) {
	dir := t.TempDir()
	s := newServer(8, "8008", dir)
	defer s.stop()

	// Initial entries in term 1: indices 1, 2, 3
	_, err := s.AppendEntries(context.Background(), &pb.AppendEntriesArgs{
		Term:         1,
		LeaderId:     2,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []*pb.LogEntry{
			{Index: 1, Term: 1, Command: `{"op":"PUT","key":"a","val":"1"}`},
			{Index: 2, Term: 1, Command: `{"op":"PUT","key":"b","val":"old"}`},
			{Index: 3, Term: 1, Command: `{"op":"PUT","key":"c","val":"drop"}`},
		},
	})
	if err != nil {
		t.Fatalf("initial AppendEntries failed: %v", err)
	}

	// Leader from term 2 overwrites index 2 and drops index 3
	reply, err := s.AppendEntries(context.Background(), &pb.AppendEntriesArgs{
		Term:         2,
		LeaderId:     3,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries: []*pb.LogEntry{
			{Index: 2, Term: 2, Command: `{"op":"PUT","key":"b","val":"new"}`},
		},
	})
	if err != nil || !reply.Success {
		t.Fatalf("conflict AppendEntries failed: reply=%+v err=%v", reply, err)
	}
	s.closeWAL()

	s2 := newServer(8, "8008", dir)
	if err := s2.readPersistedState(); err != nil {
		t.Fatalf("readPersistedState after conflict truncation failed: %v", err)
	}
	defer s2.stop()

	if s2.lastLogIndex() != 2 {
		t.Fatalf("expected lastLogIndex=2 after truncation, got %d", s2.lastLogIndex())
	}
	if s2.logEntry(2).Term != 2 || s2.logEntry(2).Command != `{"op":"PUT","key":"b","val":"new"}` {
		t.Fatalf("unexpected entry at index 2: %+v", s2.logEntry(2))
	}
}

func TestPrometheusMetricsEndpoint(t *testing.T) {
	s := newServer(1, "8001", t.TempDir())
	defer s.stop()

	s.mu.Lock()
	s.startElection()
	s.becomeLeader()
	s.mu.Unlock()

	go s.applyLoop()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := s.Put(ctx, &pb.PutRequest{Key: "m", Value: "1"}); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if _, err := s.Get(ctx, &pb.GetRequest{Key: "m"}); err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	s.mu.Lock()
	s.peers[2] = &peer{}
	s.matchIndex[2] = 0
	s.updateMetrics()
	s.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	s.metricsHandler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK from /metrics, got %d", rec.Code)
	}
	body := rec.Body.String()
	expected := []string{
		"raft_term",
		"raft_role",
		"raft_commit_index",
		"raft_elections_total",
		"raft_request_duration_seconds",
		"raft_replication_lag_entries",
	}
	for _, metric := range expected {
		if !strings.Contains(body, metric) {
			t.Fatalf("expected metric %q in /metrics output:\n%s", metric, body)
		}
	}
}
