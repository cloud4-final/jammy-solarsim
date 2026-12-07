package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

const (
	commandResultLimit = 100000
	commandReplayGrace = time.Hour
)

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

type pendingCommandState struct {
	snapshot commandState
	result   storedResult
}

func (f *fleet) loadState(path string) {
	f.stateFile = path
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		log.Printf("fleet state starts empty: %v", err)
		return
	}
	var state commandState
	if err := json.Unmarshal(raw, &state); err != nil || !state.valid() {
		log.Print("fleet state starts empty: invalid state file")
		return
	}
	f.restoreState(state)
	// A visible file may come from a rename whose directory sync failed.
	f.pendingState = &pendingCommandState{}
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
	f.curtail = activeCurtailments(state.Curtailments, now)
	for _, items := range state.Curtailments {
		for _, item := range items {
			if deadline := item.Until.Add(commandReplayGrace); deadline.After(legacyUntil) {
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
	kept := f.capResults(f.resultOrder, 0)
	for _, id := range f.resultOrder[:len(f.resultOrder)-len(kept)] {
		delete(f.results, id)
	}
	f.resultOrder = kept
}

func (s commandState) valid() bool {
	if s.Version != 1 {
		return false
	}
	for _, epoch := range s.MaxEpoch {
		if epoch < 0 {
			return false
		}
	}
	seen := make(map[string]bool, len(s.Results))
	for _, result := range s.Results {
		if result.ID == "" || seen[result.ID] || (result.cmdResult != (cmdResult{200, "acked"}) && result.cmdResult != (cmdResult{409, "stale_epoch"})) {
			return false
		}
		seen[result.ID] = true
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

func activeCurtailments(all map[string][]curtailment, now time.Time) map[string][]curtailment {
	active := make(map[string][]curtailment)
	for id, items := range all {
		for _, item := range items {
			if item.Until.After(now) {
				active[id] = append(active[id], item)
			}
		}
	}
	return active
}

// recordCommand is called with the fleet lock held. Commit the file before
// acknowledging the command or changing the live state.
func (f *fleet) recordCommand(c commandRequest, kw float64, res cmdResult) error {
	epochs := f.maxEpoch
	now := f.now()
	active := activeCurtailments(f.curtail, now)
	if res.Code == http.StatusOK {
		epochs = make(map[string]int64, len(f.maxEpoch)+1)
		for id, epoch := range f.maxEpoch {
			epochs[id] = epoch
		}
		epochs[c.AssetID] = *c.Epoch
		if c.ValidUntil.After(now) {
			active[c.AssetID] = append(active[c.AssetID], curtailment{kw, c.ValidUntil})
		}
	}
	f.pruneResults(now)
	result := storedResult{ID: c.CommandID, ReplayUntil: c.ValidUntil.Add(commandReplayGrace), cmdResult: res}
	retain := result.ReplayUntil.After(now)
	extra := 0
	if retain {
		extra = 1
	}
	order := f.capResults(f.resultOrder, extra)
	if f.stateFile != "" {
		state := commandState{Version: 1, MaxEpoch: epochs, Curtailments: active, Results: make([]storedResult, 0, len(order)+extra)}
		for _, id := range order {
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
	for _, id := range f.resultOrder[:len(f.resultOrder)-len(order)] {
		delete(f.results, id)
	}
	f.resultOrder = order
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

func (f *fleet) capResults(order []string, extra int) []string {
	if overflow := len(order) + extra - commandResultLimit; overflow > 0 {
		if !f.resultLimitWarned {
			log.Printf("WARN fleet command result safety cap of %d reached; evicting oldest results", commandResultLimit)
			f.resultLimitWarned = true
		}
		return order[overflow:]
	}
	return order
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
	file, err := os.CreateTemp(filepath.Dir(path), ".solarsim-state-*")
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
	active := activeCurtailments(f.curtail, f.now())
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
