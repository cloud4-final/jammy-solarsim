package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

const (
	commandResultLimit = 100000
	commandReplayGrace = time.Hour
)

var errCommandCapacity = errors.New("command result capacity reached")

type storedResult struct {
	ID          string    `json:"command_id"`
	ReplayUntil time.Time `json:"replay_until"`
	cmdResult
}

type commandState struct {
	Version      int                      `json:"version"`
	MaxEpoch     map[string]int64         `json:"max_epoch"`
	Results      []storedResult           `json:"results"`
	Curtailments map[string][]curtailment `json:"curtailments"`
}

type legacyCurtailment struct {
	KW    float64   `json:"reduction_kw"`
	Until time.Time `json:"valid_until"`
}

type legacyCommandState struct {
	Version      int                            `json:"version"`
	MaxEpoch     map[string]int64               `json:"max_epoch"`
	Results      []storedResult                 `json:"results"`
	Curtailments map[string][]legacyCurtailment `json:"curtailments"`
}

type pendingCommandState struct {
	snapshot commandState
	result   storedResult
}

type stateFileError struct {
	path string
	err  error
}

func (e *stateFileError) Error() string {
	return fmt.Sprintf("fleet state file %s unreadable: %v; move it aside to start empty", e.path, e.err)
}

func (e *stateFileError) Unwrap() error { return e.err }

func (f *fleet) loadState(path string) error {
	if err := f.tryLoadState(path); err != nil {
		return &stateFileError{path: path, err: err}
	}
	return nil
}

func (f *fleet) tryLoadState(path string) error {
	f.stateFile = path
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			log.Printf("fleet state starts empty: %v", err)
			return nil
		}
		return err
	}
	state, err := parseCommandState(raw, f.now())
	if err != nil {
		return err
	}
	f.restoreState(state)
	// A visible file may come from a rename whose directory sync failed.
	f.pendingState = &pendingCommandState{}
	return nil
}

func parseCommandState(raw []byte, now time.Time) (commandState, error) {
	var hdr struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(raw, &hdr); err != nil {
		return commandState{}, err
	}
	switch hdr.Version {
	case 1:
		var legacy legacyCommandState
		if err := json.Unmarshal(raw, &legacy); err != nil {
			return commandState{}, err
		}
		if !legacy.valid() {
			return commandState{}, errors.New("invalid v1 state")
		}
		return legacy.toV2(now), nil
	case 2:
		var state commandState
		if err := json.Unmarshal(raw, &state); err != nil {
			return commandState{}, err
		}
		if !state.valid() {
			return commandState{}, errors.New("invalid state")
		}
		return state, nil
	default:
		return commandState{}, fmt.Errorf("unsupported state version %d", hdr.Version)
	}
}

func (s legacyCommandState) valid() bool {
	if s.Version != 1 || !validCommonState(s.MaxEpoch, s.Results) {
		return false
	}
	for _, items := range s.Curtailments {
		for _, item := range items {
			if item.KW < 0 || item.Until.IsZero() {
				return false
			}
		}
	}
	return true
}

func (s legacyCommandState) toV2(now time.Time) commandState {
	curtailments := make(map[string][]curtailment, len(s.Curtailments))
	n := 0
	for id, items := range s.Curtailments {
		for _, item := range items {
			if !item.Until.After(now) {
				continue
			}
			curtailments[id] = append(curtailments[id], curtailment{
				InstructionID: fmt.Sprintf("legacy-%d", n),
				FromKW:        item.KW,
				ToKW:          item.KW,
				Start:         now,
				ValidUntil:    item.Until,
			})
			n++
		}
	}
	return commandState{
		Version:      2,
		MaxEpoch:     s.MaxEpoch,
		Results:      s.Results,
		Curtailments: curtailments,
	}
}

func validCommonState(maxEpoch map[string]int64, results []storedResult) bool {
	for _, epoch := range maxEpoch {
		if epoch < 0 {
			return false
		}
	}
	seen := make(map[string]bool, len(results))
	for _, result := range results {
		if result.ID == "" || seen[result.ID] || (result.cmdResult != (cmdResult{200, "acked"}) && result.cmdResult != (cmdResult{409, "stale_epoch"})) {
			return false
		}
		seen[result.ID] = true
	}
	return true
}

// Older snapshots did not include result deadlines. Retain their results
// through the latest surviving restriction and its grace period.
func (f *fleet) restoreState(state commandState) {
	now := f.now()
	legacyUntil := now.Add(commandReplayGrace)
	f.maxEpoch = state.MaxEpoch
	if f.maxEpoch == nil {
		f.maxEpoch = make(map[string]int64)
	}
	f.curtail = f.activeCurtailmentsFrom(state.Curtailments, now)
	for _, items := range state.Curtailments {
		for _, item := range items {
			if deadline := item.ValidUntil.Add(commandReplayGrace); deadline.After(legacyUntil) {
				legacyUntil = deadline
			}
		}
	}
	clear(f.results)
	f.resultOrder = f.resultOrder[:0]
	for _, result := range state.Results {
		if result.ReplayUntil.IsZero() {
			result.ReplayUntil = legacyUntil
		}
		if result.ReplayUntil.After(now) {
			f.results[result.ID] = result
			f.resultOrder = append(f.resultOrder, result.ID)
		}
	}
}

func (s commandState) valid() bool {
	if s.Version != 2 || !validCommonState(s.MaxEpoch, s.Results) {
		return false
	}
	for _, items := range s.Curtailments {
		seenInst := make(map[string]bool, len(items))
		for _, item := range items {
			if item.InstructionID == "" || seenInst[item.InstructionID] ||
				item.FromKW < 0 || item.ToKW < 0 || item.Start.IsZero() || item.ValidUntil.IsZero() {
				return false
			}
			if ref := item.ReferenceKW; ref != nil && (*ref < item.ToKW || math.IsNaN(*ref) || math.IsInf(*ref, 0)) {
				return false
			}
			seenInst[item.InstructionID] = true
		}
	}
	return true
}

func (f *fleet) activeCurtailmentsFrom(all map[string][]curtailment, now time.Time) map[string][]curtailment {
	active := make(map[string][]curtailment)
	for id, items := range all {
		rampKWs := f.rampKWsLocked(id)
		for _, item := range items {
			if item.active(now, rampKWs, f.curtailDelay) {
				active[id] = append(active[id], item)
			}
		}
	}
	return active
}

// recordCommand is called with the fleet lock held. Commit the file before
// acknowledging the command or changing the live state.
func (f *fleet) recordCommand(c commandRequest, kw float64, reference *float64, res cmdResult) error {
	now := f.now()
	f.pruneResults(now)
	if len(f.results) >= commandResultLimit {
		if !f.resultLimitWarned {
			log.Printf("WARN fleet command result capacity of %d reached; refusing new command IDs", commandResultLimit)
			f.resultLimitWarned = true
		}
		return errCommandCapacity
	}
	epochs := f.maxEpoch
	active := f.activeCurtailmentsFrom(f.curtail, now)
	if res.Code == http.StatusOK {
		epochs = make(map[string]int64, len(f.maxEpoch)+1)
		for id, epoch := range f.maxEpoch {
			epochs[id] = epoch
		}
		epochs[c.AssetID] = *c.Epoch
		rampKWs := f.rampKWsLocked(c.AssetID)
		var fromKW float64
		kept := active[c.AssetID][:0]
		for _, item := range active[c.AssetID] {
			if item.InstructionID == c.InstructionID {
				fromKW = item.appliedKW(now, rampKWs, f.curtailDelay)
			} else {
				kept = append(kept, item)
			}
		}
		next := curtailment{
			InstructionID: c.InstructionID,
			FromKW:        fromKW,
			ToKW:          kw,
			Start:         now,
			ValidUntil:    c.ValidUntil,
			ReferenceKW:   reference,
		}
		if next.active(now, rampKWs, f.curtailDelay) {
			kept = append(kept, next)
		}
		if len(kept) > 0 {
			active[c.AssetID] = kept
		} else {
			delete(active, c.AssetID)
		}
	}
	result := storedResult{ID: c.CommandID, ReplayUntil: c.ValidUntil.Add(commandReplayGrace), cmdResult: res}
	retain := result.ReplayUntil.After(now)
	extra := 0
	if retain {
		extra = 1
	}
	if f.stateFile != "" {
		state := commandState{Version: 2, MaxEpoch: epochs, Curtailments: active, Results: make([]storedResult, 0, len(f.resultOrder)+extra)}
		for _, id := range f.resultOrder {
			state.Results = append(state.Results, f.results[id])
		}
		if retain {
			state.Results = append(state.Results, result)
		}
		if err := writeCommandState(f.stateFile, state); err != nil {
			return err
		}
		if err := f.syncStateDir(filepath.Dir(f.stateFile)); err != nil {
			f.pendingState = &pendingCommandState{snapshot: state, result: result}
			return fmt.Errorf("sync state directory: %w", err)
		}
	}
	if retain {
		f.resultOrder = append(f.resultOrder, c.CommandID)
		f.results[c.CommandID] = result
	}
	f.maxEpoch, f.curtail = epochs, active
	return nil
}

func (f *fleet) pruneResults(now time.Time) {
	kept := f.resultOrder[:0]
	for _, id := range f.resultOrder {
		if f.results[id].ReplayUntil.After(now) {
			kept = append(kept, id)
		} else {
			delete(f.results, id)
		}
	}
	clear(f.resultOrder[len(kept):])
	f.resultOrder = kept
}

// confirmPendingState confirms durability of the existing file before serving
// any cached result or accepting a new command. The fleet lock must be held.
func (f *fleet) confirmPendingState() (storedResult, error) {
	pending := f.pendingState
	if pending == nil {
		return storedResult{}, nil
	}
	if err := f.syncStateDir(filepath.Dir(f.stateFile)); err != nil {
		return storedResult{}, err
	}
	if pending.result.ID != "" {
		f.restoreState(pending.snapshot)
		f.counts[pending.result.Status]++
	}
	f.pendingState = nil
	return pending.result, nil
}

func writeCommandState(path string, state commandState) error {
	return writeFleetSnapshot(path, ".solarsim-state-*", state)
}

func writeFleetSnapshot(path, tempPattern string, state any) error {
	file, err := os.CreateTemp(filepath.Dir(path), tempPattern)
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if err = json.NewEncoder(file).Encode(state); err != nil {
		return err
	}
	if err = file.Sync(); err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}

	return nil
}

func syncCommandStateDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (f *fleet) handleState(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	activeSet := "primary"
	if f.sender != nil {
		activeSet = f.sender.activeSet()
	}
	epochs := make(map[string]int64, len(f.ids))
	curtailments := make(map[string][]curtailment, len(f.ids))
	active := f.activeCurtailmentsFrom(f.curtail, f.now())
	for _, id := range f.ids {
		epochs[id] = f.maxEpoch[id]
		if len(active[id]) > 0 {
			curtailments[id] = active[id]
		}
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(struct {
		PlantIDs     []string                 `json:"plant_ids"`
		ActiveSet    string                   `json:"active_set"`
		MaxEpoch     map[string]int64         `json:"max_epoch"`
		Curtailments map[string][]curtailment `json:"active_curtailments"`
	}{f.ids, activeSet, epochs, curtailments}); err != nil {
		log.Print(fmt.Errorf("write fleet state response: %w", err))
	}
}
