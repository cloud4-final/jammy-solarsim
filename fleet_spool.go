package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const defaultRetrySpoolBytes = 64 << 20

var errRetrySpoolFull = errors.New("retry spool is full")

type spoolBatch struct {
	BatchID   string    `json:"batch_id"`
	CreatedAt time.Time `json:"created_at"`
	Wire      []byte    `json:"wire"`
	Digest    string    `json:"wire_sha256"`
	Pending   []int     `json:"pending_lanes"`
	sequence  uint64
	size      int64
}

type fleetSpool struct {
	dir      string
	lock     *os.File
	maxBytes int64
	used     int64
	next     uint64
	active   string
	batches  map[uint64]*spoolBatch
}

func openFleetSpool(cfg fleetConfig) (*fleetSpool, []*spoolBatch, error) {
	dir := cfg.retrySpoolDir
	if err := os.Mkdir(dir, 0700); err == nil {
		if err := syncCommandStateDir(filepath.Dir(dir)); err != nil {
			return nil, nil, err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return nil, nil, err
	}
	info, err := os.Stat(dir)
	if err != nil {
		return nil, nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, nil, errors.New("retry spool requires a private directory (0700)")
	}
	lock, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, nil, fmt.Errorf("lock retry spool: %w", err)
	}
	spool := &fleetSpool{dir: dir, lock: lock, maxBytes: cfg.retrySpoolBytes, active: "primary", batches: map[uint64]*spoolBatch{}}
	records, err := spool.load(cfg)
	if err != nil {
		spool.lock.Close()
		return nil, nil, err
	}
	return spool, records, nil
}

func (s *fleetSpool) load(cfg fleetConfig) ([]*spoolBatch, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	routes := make([][]string, len(cfg.targets))
	for i := range routes {
		routes[i] = cfg.addrsFor(i)
	}
	identityJSON, err := json.Marshal(struct {
		Producer string
		Compress string
		Routes   [][]string
		Fallback []string
	}{cfg.producerID, cfg.compress, routes, cfg.fallback})
	if err != nil {
		return nil, err
	}
	identity := fmt.Sprintf("v1:%x", sha256.Sum256(identityJSON))
	identityPath := filepath.Join(s.dir, "identity")
	onDisk, err := os.ReadFile(identityPath)
	if errors.Is(err, os.ErrNotExist) {
		for _, entry := range entries {
			if strings.HasSuffix(entry.Name(), ".json") {
				return nil, errors.New("retry spool has batches but no route identity")
			}
		}
		if err := writeFleetSnapshot(identityPath, ".solarsim-spool-*", identity); err != nil {
			return nil, err
		}
	} else {
		var previous string
		if err != nil {
			return nil, err
		}
		if json.Unmarshal(onDisk, &previous) != nil || previous != identity {
			return nil, errors.New("retry spool producer, destinations or compression differ from the saved configuration")
		}
	}

	rawActive, err := os.ReadFile(filepath.Join(s.dir, "active"))
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, err
	default:
		if json.Unmarshal(rawActive, &s.active) != nil ||
			(s.active != "primary" && (s.active != "fallback" || len(cfg.fallback) == 0)) {
			return nil, errors.New("invalid retry spool active destination set")
		}
	}

	var records []*spoolBatch
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".solarsim-spool-") {
			if err := os.Remove(filepath.Join(s.dir, name)); err != nil {
				return nil, err
			}
			continue
		}
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		seq, err := strconv.ParseUint(strings.TrimSuffix(name, ".json"), 10, 64)
		if err != nil || seq == 0 || seq <= s.next || name != spoolName(seq) || !entry.Type().IsRegular() {
			return nil, fmt.Errorf("invalid retry spool file %q", name)
		}
		file, err := os.Open(filepath.Join(s.dir, name))
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(io.LimitReader(file, s.maxBytes-s.used+1))
		file.Close()
		if err != nil {
			return nil, err
		}
		size := int64(len(data))
		if size > s.maxBytes-s.used {
			return nil, errors.New("saved retry spool exceeds configured byte limit")
		}
		record := &spoolBatch{sequence: seq, size: size}
		if err := json.Unmarshal(data, record); err != nil || !record.valid(len(routes)) {
			return nil, fmt.Errorf("invalid or corrupt retry spool batch %q", name)
		}
		s.next = seq
		s.used += size
		s.batches[seq] = record
		records = append(records, record)
	}
	if err := syncCommandStateDir(s.dir); err != nil {
		return nil, err
	}
	return records, nil
}

func (r *spoolBatch) valid(lanes int) bool {
	if r.BatchID == "" || r.CreatedAt.IsZero() || len(r.Wire) == 0 || len(r.Pending) == 0 ||
		r.Digest != fmt.Sprintf("%x", sha256.Sum256(r.Wire)) {
		return false
	}
	previous := -1
	for _, lane := range r.Pending {
		if lane <= previous || lane >= lanes {
			return false
		}
		previous = lane
	}
	return true
}

func spoolName(sequence uint64) string {
	return fmt.Sprintf("%020d.json", sequence)
}

func (s *fleetSpool) stage(batchID string, wire []byte, created time.Time, lanes int) (*spoolBatch, error) {
	record := &spoolBatch{
		BatchID: batchID, Wire: wire, Digest: fmt.Sprintf("%x", sha256.Sum256(wire)),
		CreatedAt: created, Pending: make([]int, lanes), sequence: s.next + 1,
	}
	if record.sequence == 0 {
		return nil, errors.New("retry spool sequence exhausted")
	}
	for i := range record.Pending {
		record.Pending[i] = i
	}
	if err := s.write(record); err != nil {
		return nil, err
	}
	s.next = record.sequence
	s.batches[record.sequence] = record
	return record, nil
}

func (s *fleetSpool) write(record *spoolBatch) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	size := int64(len(data)) + 1 // writeFleetSnapshot includes the encoder newline.
	if size > s.maxBytes-s.used+record.size {
		return fmt.Errorf("%w: byte limit reached", errRetrySpoolFull)
	}
	path := filepath.Join(s.dir, spoolName(record.sequence))
	if err := writeFleetSnapshot(path, ".solarsim-spool-*", json.RawMessage(data)); err != nil {
		return err
	}
	if err := syncCommandStateDir(s.dir); err != nil {
		return err
	}
	s.used += size - record.size
	record.size = size
	return nil
}

func (s *fleetSpool) complete(sequence uint64, lane int) error {
	record := s.batches[sequence]
	if record == nil {
		return errors.New("retry spool batch not found")
	}
	i := slices.Index(record.Pending, lane)
	if i < 0 {
		return errors.New("retry spool lane already completed")
	}
	if len(record.Pending) > 1 {
		record.Pending = slices.Delete(record.Pending, i, i+1)
		return s.write(record)
	}
	if err := os.Remove(filepath.Join(s.dir, spoolName(sequence))); err != nil {
		return err
	}
	if err := syncCommandStateDir(s.dir); err != nil {
		return err
	}
	s.used -= record.size
	delete(s.batches, sequence)
	return nil
}

func (s *fleetSpool) saveActive(active string) error {
	if err := writeFleetSnapshot(filepath.Join(s.dir, "active"), ".solarsim-spool-*", active); err != nil {
		return err
	}
	if err := syncCommandStateDir(s.dir); err != nil {
		return err
	}
	s.active = active
	return nil
}

func (s *fleetSender) attachSpool(spool *fleetSpool, records []*spoolBatch, sendWire func(context.Context, string, []byte) sendResult) {
	s.spool = spool
	s.active = spool.active
	s.spoolErrors = make(chan error, 1)
	for _, record := range records {
		s.enqueueSpoolRecord(record, sendWire)
	}
}

func (s *fleetSender) enqueueSpoolRecord(record *spoolBatch, sendWire func(context.Context, string, []byte) sendResult) {
	s.spooledWire = record.Wire
	for _, pending := range record.Pending {
		lane := s.lanes[pending]
		lane.queue = append(lane.queue, &queuedBatch{
			batchID: record.BatchID, createdAt: record.CreatedAt, spoolSequence: record.sequence,
			send: func(ctx context.Context, target string) sendResult {
				return sendWire(ctx, target, record.Wire)
			},
		})
	}
}

func (s *fleetSender) resumePending(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, lane := range s.lanes {
		s.kickLaneLocked(ctx, lane, s.now())
	}
}

func (s *fleetSender) stagePending(ctx context.Context, batchID string, wire []byte, sendWire func(context.Context, string, []byte) sendResult) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.spoolFailure != nil {
		return false, s.spoolFailure
	}
	for _, lane := range s.lanes {
		if len(lane.queue) >= s.cfg.retryBuffer {
			s.warnSpoolFullLocked("lane capacity reached")
			return false, nil
		}
	}
	record, err := s.spool.stage(batchID, wire, s.now(), len(s.lanes))
	if errors.Is(err, errRetrySpoolFull) {
		s.warnSpoolFullLocked("byte capacity reached")
		return false, nil
	}
	if err != nil {
		return false, s.failSpoolLocked(err)
	}
	s.batchesGenerated++
	s.enqueueSpoolRecord(record, sendWire)
	for _, lane := range s.lanes {
		s.kickLaneLocked(ctx, lane, s.now())
	}
	return true, nil
}

func (s *fleetSender) warnSpoolFullLocked(reason string) {
	s.spoolBlocked++
	now := s.now()
	if s.lastSpoolWarning.IsZero() || now.Sub(s.lastSpoolWarning) >= sendLogSuppressionInterval {
		log.Printf("solarsim retry spool paused intake: %s; saved batches retained, blocked=%d", reason, s.spoolBlocked)
		s.lastSpoolWarning = now
	}
}

func (s *fleetSender) failSpoolLocked(err error) error {
	if s.spoolFailure == nil {
		s.spoolFailure = fmt.Errorf("fleet retry spool: %w", err)
		s.spoolErrors <- s.spoolFailure
	}
	return s.spoolFailure
}

func (s *fleetSender) completePendingLocked(lane *deliveryLane, item *queuedBatch) bool {
	if s.spool == nil || s.spoolFailure != nil {
		return s.spool == nil
	}
	if err := s.spool.complete(item.spoolSequence, lane.index); err != nil {
		s.failSpoolLocked(err)
		return false
	}
	return true
}

// latestSpooledWire is the newest batch that entered the durable queue.
func (s *fleetSender) latestSpooledWire() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spooledWire
}
