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

const commandResultLimit = 10000

type storedResult struct {
	ID string `json:"command_id"`
	cmdResult
}

type commandState struct {
	Version      int                      `json:"version"`
	MaxEpoch     map[string]int64         `json:"max_epoch"`
	Results      []storedResult           `json:"results"`
	Curtailments map[string][]curtailment `json:"curtailments"`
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
	for id, epoch := range state.MaxEpoch {
		f.maxEpoch[id] = epoch
	}
	f.curtail = activeCurtailments(state.Curtailments, f.now())
	for _, result := range state.Results {
		f.results[result.ID] = result.cmdResult
		f.resultOrder = append(f.resultOrder, result.ID)
	}
}

func (s commandState) valid() bool {
	if s.Version != 1 || len(s.Results) > commandResultLimit {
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
	active := activeCurtailments(f.curtail, f.now())
	if res.Code == http.StatusOK {
		epochs = make(map[string]int64, len(f.maxEpoch)+1)
		for id, epoch := range f.maxEpoch {
			epochs[id] = epoch
		}
		epochs[c.AssetID] = *c.Epoch
		if c.ValidUntil.After(f.now()) {
			active[c.AssetID] = append(active[c.AssetID], curtailment{kw, c.ValidUntil})
		}
	}
	order := f.resultOrder
	if len(order) == commandResultLimit {
		order = order[1:]
	}
	if f.stateFile != "" {
		state := commandState{Version: 1, MaxEpoch: epochs, Curtailments: active, Results: make([]storedResult, 0, len(order)+1)}
		for _, id := range order {
			state.Results = append(state.Results, storedResult{id, f.results[id]})
		}
		state.Results = append(state.Results, storedResult{c.CommandID, res})
		if err := writeCommandState(f.stateFile, state); err != nil {
			return err
		}
		if err := f.syncStateDir(filepath.Dir(f.stateFile)); err != nil {
			f.pendingState = &state
			return fmt.Errorf("sync state directory: %w", err)
		}
	}
	if len(f.resultOrder) == commandResultLimit {
		delete(f.results, f.resultOrder[0])
	}
	f.resultOrder = append(order, c.CommandID)
	f.results[c.CommandID] = res
	f.maxEpoch, f.curtail = epochs, active
	return nil
}

// confirmPendingState retries durability of the existing rename before serving
// any cached result or accepting a new command. The fleet lock must be held.
func (f *fleet) confirmPendingState() error {
	state := f.pendingState
	if state == nil {
		return nil
	}
	if err := f.syncStateDir(filepath.Dir(f.stateFile)); err != nil {
		return err
	}
	f.maxEpoch, f.curtail = state.MaxEpoch, state.Curtailments
	clear(f.results)
	f.resultOrder = f.resultOrder[:0]
	for _, result := range state.Results {
		f.results[result.ID] = result.cmdResult
		f.resultOrder = append(f.resultOrder, result.ID)
	}
	f.counts[state.Results[len(state.Results)-1].Status]++
	f.pendingState = nil
	return nil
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
