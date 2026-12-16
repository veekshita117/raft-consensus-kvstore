package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/raft-kv/pb"
)

const maxWALRecordSize = 64 * 1024 * 1024 // 64 MiB sanity bound

type persistedSnapshot struct {
	LastIncludedIndex int32  `json:"lastIncludedIndex"`
	LastIncludedTerm  int32  `json:"lastIncludedTerm"`
	Data              []byte `json:"data"`
	CRC32             uint32 `json:"crc32"`
}

func (s *server) stateDir() string {
	if s.dataDir == "" {
		return "."
	}
	return s.dataDir
}

func (s *server) stateFilePath() string {
	return filepath.Join(s.stateDir(), fmt.Sprintf("raft_state_%d.json", s.id))
}

func (s *server) walFilePath() string {
	return filepath.Join(s.stateDir(), fmt.Sprintf("raft_wal_%d.log", s.id))
}

func (s *server) snapshotFilePath() string {
	return filepath.Join(s.stateDir(), fmt.Sprintf("raft_snap_%d.json", s.id))
}

func writeFileAtomic(dir, targetPath string, data []byte) error {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}

	tmpFile, err := os.CreateTemp(dir, filepath.Base(targetPath)+".tmp.*")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("fsync temp file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}

	if err := os.Rename(tmpPath, targetPath); err != nil {
		return fmt.Errorf("rename file: %w", err)
	}
	cleanup = false

	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open data dir for fsync: %w", err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return fmt.Errorf("fsync data dir: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close data dir: %w", closeErr)
	}
	return nil
}

func encodeWALRecord(e *pb.LogEntry) []byte {
	cmdBytes := []byte(e.Command)
	payloadLen := 12 + len(cmdBytes)
	rec := make([]byte, 8+payloadLen)
	payload := rec[8:]
	binary.BigEndian.PutUint32(payload[0:4], uint32(e.Term))
	binary.BigEndian.PutUint32(payload[4:8], uint32(e.Index))
	binary.BigEndian.PutUint32(payload[8:12], uint32(len(cmdBytes)))
	copy(payload[12:], cmdBytes)

	binary.BigEndian.PutUint32(rec[0:4], uint32(payloadLen))
	binary.BigEndian.PutUint32(rec[4:8], crc32.ChecksumIEEE(payload))
	return rec
}

func decodeWALPayload(payload []byte) (*pb.LogEntry, error) {
	if len(payload) < 12 {
		return nil, errors.New("payload too short")
	}
	term := int32(binary.BigEndian.Uint32(payload[0:4]))
	index := int32(binary.BigEndian.Uint32(payload[4:8]))
	cmdLen := binary.BigEndian.Uint32(payload[8:12])
	if int(cmdLen) != len(payload)-12 {
		return nil, errors.New("command length mismatch")
	}
	return &pb.LogEntry{
		Term:    term,
		Index:   index,
		Command: string(payload[12:]),
	}, nil
}

func snapshotCRC(index int32, term int32, data []byte) uint32 {
	h := crc32.NewIEEE()
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(index))
	binary.BigEndian.PutUint32(hdr[4:8], uint32(term))
	_, _ = h.Write(hdr[:])
	_, _ = h.Write(data)
	return h.Sum32()
}

// persistMeta atomically persists currentTerm and votedFor. Must be called with s.mu held.
func (s *server) persistMeta() error {
	state := RaftState{
		CurrentTerm: s.currentTerm,
		VotedFor:    s.votedFor,
	}
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal meta: %w", err)
	}
	return writeFileAtomic(s.stateDir(), s.stateFilePath(), data)
}

// persistState persists metadata and rewrites the WAL to match s.log. Must be called with s.mu held.
func (s *server) persistState() error {
	if err := s.persistMeta(); err != nil {
		return err
	}
	return s.walRewriteFromLog()
}

func (s *server) ensureWALOpen() error {
	if s.walFile != nil {
		return nil
	}
	dir := s.stateDir()
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}
	f, err := os.OpenFile(s.walFilePath(), os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return fmt.Errorf("open wal file: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("stat wal file: %w", err)
	}
	if _, err := f.Seek(info.Size(), io.SeekStart); err != nil {
		_ = f.Close()
		return fmt.Errorf("seek wal file: %w", err)
	}
	s.walFile = f
	s.walSize = info.Size()
	return nil
}

func (s *server) closeWAL() {
	if s.walFile != nil {
		_ = s.walFile.Close()
		s.walFile = nil
	}
}

// walAppend appends entries to the WAL and fsyncs before returning. Must be called with s.mu held.
func (s *server) walAppend(entries []*pb.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	if err := s.ensureWALOpen(); err != nil {
		return err
	}

	var buf bytes.Buffer
	newOffsets := make([]int64, 0, len(entries))
	curOffset := s.walSize
	for _, e := range entries {
		rec := encodeWALRecord(e)
		newOffsets = append(newOffsets, curOffset)
		buf.Write(rec)
		curOffset += int64(len(rec))
	}

	if _, err := s.walFile.Seek(s.walSize, io.SeekStart); err != nil {
		return fmt.Errorf("seek wal for append: %w", err)
	}
	if _, err := s.walFile.Write(buf.Bytes()); err != nil {
		_ = s.walFile.Truncate(s.walSize)
		return fmt.Errorf("write wal: %w", err)
	}
	if err := s.walFile.Sync(); err != nil {
		_ = s.walFile.Truncate(s.walSize)
		return fmt.Errorf("fsync wal: %w", err)
	}

	s.walOffsets = append(s.walOffsets, newOffsets...)
	s.walSize = curOffset
	return nil
}

// walTruncateAndAppend truncates the WAL so only keepLen entries of s.log remain (including anchor at 0),
// then appends newEntries and fsyncs. Must be called with s.mu held.
func (s *server) walTruncateAndAppend(keepLen int, newEntries []*pb.LogEntry) error {
	if keepLen < 1 {
		keepLen = 1
	}
	if err := s.ensureWALOpen(); err != nil {
		return err
	}

	var targetOffset int64
	if keepLen == 1 {
		targetOffset = 0
	} else {
		if keepLen-1 > len(s.walOffsets) {
			return fmt.Errorf("wal offset out of bounds for keepLen=%d (offsets=%d)", keepLen, len(s.walOffsets))
		}
		if keepLen-1 == len(s.walOffsets) {
			targetOffset = s.walSize
		} else {
			targetOffset = s.walOffsets[keepLen-1]
		}
	}

	if err := s.walFile.Truncate(targetOffset); err != nil {
		return fmt.Errorf("truncate wal: %w", err)
	}
	if _, err := s.walFile.Seek(targetOffset, io.SeekStart); err != nil {
		return fmt.Errorf("seek wal after truncate: %w", err)
	}

	var buf bytes.Buffer
	newOffsets := make([]int64, 0, len(newEntries))
	curOffset := targetOffset
	for _, e := range newEntries {
		rec := encodeWALRecord(e)
		newOffsets = append(newOffsets, curOffset)
		buf.Write(rec)
		curOffset += int64(len(rec))
	}

	if buf.Len() > 0 {
		if _, err := s.walFile.Write(buf.Bytes()); err != nil {
			_ = s.walFile.Truncate(targetOffset)
			return fmt.Errorf("write wal after truncate: %w", err)
		}
	}
	if err := s.walFile.Sync(); err != nil {
		return fmt.Errorf("fsync wal after truncate: %w", err)
	}

	s.walOffsets = append([]int64(nil), s.walOffsets[:keepLen-1]...)
	s.walOffsets = append(s.walOffsets, newOffsets...)
	s.walSize = curOffset
	return nil
}

func (s *server) walRewriteFromLog() error {
	dir := s.stateDir()
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}

	var buf bytes.Buffer
	newOffsets := make([]int64, 0, max(0, len(s.log)-1))
	var curOffset int64
	for i := 1; i < len(s.log); i++ {
		rec := encodeWALRecord(s.log[i])
		newOffsets = append(newOffsets, curOffset)
		buf.Write(rec)
		curOffset += int64(len(rec))
	}

	if err := writeFileAtomic(dir, s.walFilePath(), buf.Bytes()); err != nil {
		return err
	}

	s.closeWAL()
	f, err := os.OpenFile(s.walFilePath(), os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return fmt.Errorf("reopen wal file: %w", err)
	}
	if _, err := f.Seek(curOffset, io.SeekStart); err != nil {
		_ = f.Close()
		return fmt.Errorf("seek reopened wal: %w", err)
	}
	s.walFile = f
	s.walOffsets = newOffsets
	s.walSize = curOffset
	return nil
}

func (s *server) persistSnapshotFile(index int32, term int32, data []byte) error {
	snap := persistedSnapshot{
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
		Data:              data,
		CRC32:             snapshotCRC(index, term, data),
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}
	return writeFileAtomic(s.stateDir(), s.snapshotFilePath(), raw)
}

func (s *server) readPersistedSnapshot() (*persistedSnapshot, error) {
	raw, err := os.ReadFile(s.snapshotFilePath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read snapshot file %s: %w", s.snapshotFilePath(), err)
	}
	var snap persistedSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("corrupt snapshot file %s: %w", s.snapshotFilePath(), err)
	}
	if snap.CRC32 != snapshotCRC(snap.LastIncludedIndex, snap.LastIncludedTerm, snap.Data) {
		return nil, fmt.Errorf("corrupt snapshot file %s: checksum mismatch", s.snapshotFilePath())
	}
	return &snap, nil
}

type snapshotPayload struct {
	KV            []byte           `json:"kv"`
	ClientLastSeq map[string]int64 `json:"clientLastSeq,omitempty"`
}

func (s *server) encodeSnapshotPayload() ([]byte, error) {
	kvBytes, err := s.kv.Snapshot()
	if err != nil {
		return nil, err
	}
	seqs := make(map[string]int64, len(s.clientLastSeq))
	for k, v := range s.clientLastSeq {
		seqs[k] = v
	}
	return json.Marshal(snapshotPayload{
		KV:            kvBytes,
		ClientLastSeq: seqs,
	})
}

func (s *server) restoreSnapshotPayload(data []byte) error {
	var payload snapshotPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	if err := s.kv.Restore(payload.KV); err != nil {
		return err
	}
	restoredSeqs := make(map[string]int64, len(payload.ClientLastSeq))
	for k, v := range payload.ClientLastSeq {
		restoredSeqs[k] = v
	}
	s.clientLastSeq = restoredSeqs
	return nil
}

// must be called during initialization before starting listeners
func (s *server) readPersistedState() error {
	// 1. Metadata
	filename := s.stateFilePath()
	data, err := os.ReadFile(filename)
	if err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("read state file %s: %w", filename, err)
		}
	} else {
		var state RaftState
		if err := json.Unmarshal(data, &state); err != nil {
			return fmt.Errorf("corrupt state file %s: %w", filename, err)
		}
		s.currentTerm = state.CurrentTerm
		s.votedFor = state.VotedFor
	}

	// 2. Snapshot (if any)
	snap, err := s.readPersistedSnapshot()
	if err != nil {
		return err
	}
	if snap != nil {
		if err := s.restoreSnapshotPayload(snap.Data); err != nil {
			return fmt.Errorf("restore snapshot payload: %w", err)
		}
		s.lastIncludedIndex = int(snap.LastIncludedIndex)
		s.lastIncludedTerm = snap.LastIncludedTerm
		s.snapshotData = append([]byte(nil), snap.Data...)
		s.commitIndex = s.lastIncludedIndex
		s.lastApplied = s.lastIncludedIndex
		s.log = []*pb.LogEntry{{
			Index:   snap.LastIncludedIndex,
			Term:    snap.LastIncludedTerm,
			Command: "",
		}}
	} else {
		s.lastIncludedIndex = 0
		s.lastIncludedTerm = 0
		s.log = []*pb.LogEntry{{
			Index:   0,
			Term:    0,
			Command: "",
		}}
	}

	// 3. Write-ahead log
	walPath := s.walFilePath()
	f, err := os.OpenFile(walPath, os.O_RDWR, 0644)
	if err != nil {
		if os.IsNotExist(err) {
			log.Printf("[Node %d] Restored state from disk: currentTerm=%d, votedFor=%d, lastIncludedIndex=%d, logLen=%d",
				s.id, s.currentTerm, s.votedFor, s.lastIncludedIndex, len(s.log))
			return nil
		}
		return fmt.Errorf("open wal file %s: %w", walPath, err)
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("stat wal file %s: %w", walPath, err)
	}
	fileSize := info.Size()

	var offset int64
	var offsets []int64
	skippedPrefix := false
	var hdr [8]byte

	for offset < fileSize {
		n, err := io.ReadFull(f, hdr[:])
		if err != nil {
			if err == io.EOF && n == 0 {
				break
			}
			// Torn final header
			log.Printf("[Node %d] Truncating torn WAL header at offset %d", s.id, offset)
			if terr := f.Truncate(offset); terr != nil {
				_ = f.Close()
				return fmt.Errorf("truncate torn wal header: %w", terr)
			}
			if serr := f.Sync(); serr != nil {
				_ = f.Close()
				return fmt.Errorf("sync truncated wal: %w", serr)
			}
			break
		}

		payloadLen := int64(binary.BigEndian.Uint32(hdr[0:4]))
		expectedCRC := binary.BigEndian.Uint32(hdr[4:8])

		if payloadLen < 12 || payloadLen > maxWALRecordSize || offset+8+payloadLen > fileSize {
			if offset+8+payloadLen > fileSize || offset+8+payloadLen == fileSize {
				log.Printf("[Node %d] Truncating torn WAL record at offset %d (len=%d, fileSize=%d)", s.id, offset, payloadLen, fileSize)
				if terr := f.Truncate(offset); terr != nil {
					_ = f.Close()
					return fmt.Errorf("truncate torn wal record: %w", terr)
				}
				if serr := f.Sync(); serr != nil {
					_ = f.Close()
					return fmt.Errorf("sync truncated wal: %w", serr)
				}
				break
			}
			_ = f.Close()
			return fmt.Errorf("corrupt WAL record length %d at offset %d", payloadLen, offset)
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(f, payload); err != nil {
			log.Printf("[Node %d] Truncating incomplete WAL payload at offset %d", s.id, offset)
			if terr := f.Truncate(offset); terr != nil {
				_ = f.Close()
				return fmt.Errorf("truncate incomplete wal payload: %w", terr)
			}
			if serr := f.Sync(); serr != nil {
				_ = f.Close()
				return fmt.Errorf("sync truncated wal: %w", serr)
			}
			break
		}

		if crc32.ChecksumIEEE(payload) != expectedCRC {
			if offset+8+payloadLen == fileSize {
				log.Printf("[Node %d] Truncating torn final WAL record with CRC mismatch at offset %d", s.id, offset)
				if terr := f.Truncate(offset); terr != nil {
					_ = f.Close()
					return fmt.Errorf("truncate torn wal crc mismatch: %w", terr)
				}
				if serr := f.Sync(); serr != nil {
					_ = f.Close()
					return fmt.Errorf("sync truncated wal: %w", serr)
				}
				break
			}
			_ = f.Close()
			return fmt.Errorf("corrupt WAL record at offset %d: checksum mismatch", offset)
		}

		entry, err := decodeWALPayload(payload)
		if err != nil {
			if offset+8+payloadLen == fileSize {
				log.Printf("[Node %d] Truncating malformed final WAL record at offset %d", s.id, offset)
				if terr := f.Truncate(offset); terr != nil {
					_ = f.Close()
					return fmt.Errorf("truncate malformed wal record: %w", terr)
				}
				if serr := f.Sync(); serr != nil {
					_ = f.Close()
					return fmt.Errorf("sync truncated wal: %w", serr)
				}
				break
			}
			_ = f.Close()
			return fmt.Errorf("corrupt WAL payload at offset %d: %w", offset, err)
		}

		if int(entry.Index) <= s.lastIncludedIndex {
			skippedPrefix = true
			offset += 8 + payloadLen
			continue
		}

		expectedIdx := s.lastIncludedIndex + len(s.log)
		if int(entry.Index) != expectedIdx {
			_ = f.Close()
			return fmt.Errorf("corrupt WAL: expected index %d, got %d", expectedIdx, entry.Index)
		}

		offsets = append(offsets, offset)
		s.log = append(s.log, entry)
		offset += 8 + payloadLen
	}

	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		_ = f.Close()
		return fmt.Errorf("seek wal end: %w", err)
	}

	s.walFile = f
	s.walOffsets = offsets
	s.walSize = offset

	if skippedPrefix {
		if err := s.walRewriteFromLog(); err != nil {
			return fmt.Errorf("compact wal prefix on startup: %w", err)
		}
	}

	log.Printf("[Node %d] Restored state from disk: currentTerm=%d, votedFor=%d, lastIncludedIndex=%d, logLen=%d",
		s.id, s.currentTerm, s.votedFor, s.lastIncludedIndex, len(s.log))
	return nil
}

// takeSnapshot persists a snapshot at s.lastApplied and compacts the log and WAL.
// Must be called with s.mu held.
func (s *server) takeSnapshot() error {
	if s.lastApplied <= s.lastIncludedIndex {
		return nil
	}
	snapIndex := s.lastApplied
	snapTerm := s.logTerm(snapIndex)
	snapData, err := s.encodeSnapshotPayload()
	if err != nil {
		return fmt.Errorf("encode snapshot: %w", err)
	}
	if err := s.persistSnapshotFile(int32(snapIndex), snapTerm, snapData); err != nil {
		return fmt.Errorf("persist snapshot: %w", err)
	}

	pos := snapIndex - s.lastIncludedIndex
	suffix := append([]*pb.LogEntry(nil), s.log[pos+1:]...)
	newLog := make([]*pb.LogEntry, 0, 1+len(suffix))
	newLog = append(newLog, &pb.LogEntry{
		Index:   int32(snapIndex),
		Term:    snapTerm,
		Command: "",
	})
	newLog = append(newLog, suffix...)

	oldLog := s.log
	oldIdx := s.lastIncludedIndex
	oldTerm := s.lastIncludedTerm
	oldSnap := s.snapshotData
	s.log = newLog
	s.lastIncludedIndex = snapIndex
	s.lastIncludedTerm = snapTerm
	s.snapshotData = snapData

	if err := s.walRewriteFromLog(); err != nil {
		s.log = oldLog
		s.lastIncludedIndex = oldIdx
		s.lastIncludedTerm = oldTerm
		s.snapshotData = oldSnap
		return fmt.Errorf("compact wal after snapshot: %w", err)
	}

	log.Printf("[Node %d] Compacted log via snapshot at index %d (term %d), remaining log entries=%d",
		s.id, snapIndex, snapTerm, len(s.log)-1)
	return nil
}
