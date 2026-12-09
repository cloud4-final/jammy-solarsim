package main

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestFleetStateSurvivesRestart(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "state.json")
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	post(t, f, cmd("expired", testIDs[0], 4, "8", c.now().Add(time.Second)))
	post(t, f, cmd("keep", testIDs[0], 5, "2", c.now().Add(time.Minute)))
	c.add(2 * time.Second)
	f = newFleet(testIDs, c.now)
	f.loadState(path)
	if code, _ := post(t, f, cmd("stale", testIDs[0], 4, "5", c.now().Add(time.Minute))); code != 409 {
		t.Fatal(code)
	}
	if code, _ := post(t, f, cmd("expired", testIDs[0], 4, "5", c.now().Add(time.Minute))); code != 200 {
		t.Fatal(code)
	}
	if got := f.outputKW(testIDs[0], 12, f.now()); got != 10 {
		t.Fatal(got)
	}
}

func TestFleetCommandStateWriteFailureCanRetry(t *testing.T) {
	c := newClock()
	dir := filepath.Join(t.TempDir(), "state")
	path := filepath.Join(dir, "fleet.json")
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	body := cmd("retry", testIDs[0], 5, "2", c.now().Add(time.Minute))
	if code, _ := post(t, f, body); code != 500 {
		t.Fatal(code)
	}
	if got := f.outputKW(testIDs[0], 12, f.now()); got != 12 {
		t.Fatal(got)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if code, _ := post(t, f, body); code != 200 {
		t.Fatal(code)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatal(info.Mode())
	}
}

func TestFleetCommandStateProtectsUnexpiredResultsAtCapacity(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "state.json")
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	until := c.now().Add(time.Minute)
	old := cmd("old", testIDs[0], 1, "2", until)
	if code, _ := post(t, f, old); code != 200 {
		t.Fatal(code)
	}
	for i := 1; i < commandResultLimit-1; i++ {
		id := strconv.Itoa(i)
		f.resultOrder = append(f.resultOrder, id)
		f.results[id] = storedResult{ID: id, ReplayUntil: until.Add(time.Hour), cmdResult: cmdResult{200, "acked"}}
	}
	if code, _ := post(t, f, cmd("last-slot", testIDs[1], 2, "1", until)); code != 200 {
		t.Fatal(code)
	}

	f = newFleet(testIDs, c.now)
	f.loadState(path)
	var logs bytes.Buffer
	originalLog := log.Writer()
	log.SetOutput(io.MultiWriter(originalLog, &logs))
	defer log.SetOutput(originalLog)
	for _, id := range []string{"new", "another-new"} {
		if code, status := post(t, f, cmd(id, testIDs[0], 2, "1", until)); code != 500 || status != `{"status":"capacity"}` {
			t.Fatalf("new ID at capacity: %d %s", code, status)
		}
	}
	if len(f.results) != commandResultLimit || strings.Count(logs.String(), "WARN") != 1 {
		t.Fatalf("results=%d, logs=%s", len(f.results), logs.String())
	}
	for _, epoch := range []int{1, 0} {
		if code, status := post(t, f, cmd("old", testIDs[0], epoch, "2", until)); code != 200 || status != `{"status":"acked"}` {
			t.Fatalf("protected result at capacity: %d %s", code, status)
		}
	}
	if got := f.outputKW(testIDs[0], 12, f.now()); got != 10 {
		t.Fatalf("capacity rejection or replay changed power: %v kW", got)
	}

	c.add(time.Minute + time.Hour)
	if code, status := post(t, f, cmd("new", testIDs[0], 2, "1", c.now().Add(time.Minute))); code != 200 || status != `{"status":"acked"}` {
		t.Fatalf("new ID after expiry: %d %s", code, status)
	}
	if len(f.results) != 1 {
		t.Fatalf("expired results retained: %d results", len(f.results))
	}
}

func TestFleetCorruptStateStartsEmpty(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(path, []byte(`{"version":1,"max_epoch":{"plant-test-01":99},"results":[{}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	if code, _ := post(t, f, cmd("first", testIDs[0], 1, "1", c.now().Add(time.Minute))); code != 200 {
		t.Fatal(code)
	}
}

func TestFleetCommandDirectorySyncCanRetry(t *testing.T) {
	c := newClock()
	path := filepath.Join(t.TempDir(), "fleet.json")
	f := newFleet(testIDs, c.now)
	f.loadState(path)
	until := c.now().Add(time.Minute)
	older := cmd("older", testIDs[0], 4, "1", until)
	pending := cmd("pending", testIDs[0], 5, "2", until)
	next := cmd("next", testIDs[0], 6, "4", until)
	if code, _ := post(t, f, older); code != 200 {
		t.Fatal(code)
	}
	fail := true
	attempts := 0
	f.syncStateDir = func(dir string) error {
		attempts++
		if fail {
			return os.ErrPermission
		}
		return syncCommandStateDir(dir)
	}
	for _, body := range []string{pending, pending, older, next} {
		if code, status := post(t, f, body); code != 500 || status != `{"status":"error"}` {
			t.Fatalf("pending durability: %d %s", code, status)
		}
	}
	if attempts != 4 {
		t.Fatalf("directory sync attempted %d times, want 4", attempts)
	}
	if got := f.outputKW(testIDs[0], 12, f.now()); got != 11 {
		t.Fatalf("unconfirmed curtailment applied: %v", got)
	}
	fail = false
	if code, status := post(t, f, pending); code != 200 || status != `{"status":"acked"}` {
		t.Fatalf("pending command retry: %d %s", code, status)
	}
	if attempts != 5 {
		t.Fatalf("retry rewrote or failed to sync pending snapshot: %d sync attempts", attempts)
	}
	if got := f.outputKW(testIDs[0], 12, f.now()); got != 9 {
		t.Fatalf("confirmed curtailment was not applied once: %v", got)
	}
	if code, _ := post(t, f, next); code != 200 {
		t.Fatalf("new command after sync: %d", code)
	}
	f = newFleet(testIDs, c.now)
	f.loadState(path)
	if got := f.outputKW(testIDs[0], 12, f.now()); got != 5 {
		t.Fatalf("restored power: %v", got)
	}
}

func TestFleetReplayWindowSurvivesWritesAndRestart(t *testing.T) {
	for _, pruneOnLoad := range []bool{false, true} {
		t.Run("prune_on_load="+strconv.FormatBool(pruneOnLoad), func(t *testing.T) {
			c := newClock()
			path := filepath.Join(t.TempDir(), "fleet.json")
			f := newFleet(testIDs, c.now)
			f.loadState(path)
			until := c.now().Add(time.Minute)
			assertPost := func(body string, want int, status string) {
				t.Helper()
				if code, got := post(t, f, body); code != want || got != status {
					t.Fatalf("got %d %s, want %d %s", code, got, want, status)
				}
			}
			original := cmd("old", testIDs[0], 1, "2", until)
			assertPost(original, 200, `{"status":"acked"}`)
			// Seed the size of the former count limit before writing a new result.
			for i := range 9999 {
				id := strconv.Itoa(i)
				f.resultOrder = append(f.resultOrder, id)
				f.results[id] = storedResult{ID: id, ReplayUntil: until.Add(time.Hour), cmdResult: cmdResult{200, "acked"}}
			}
			assertPost(cmd("newer", testIDs[0], 2, "1", until), 200, `{"status":"acked"}`)
			assertPost(original, 200, `{"status":"acked"}`)
			if got := f.outputKW(testIDs[0], 12, f.now()); got != 9 {
				t.Fatalf("active command replay reapplied reduction: %v", got)
			}
			c.add(time.Hour)
			f = newFleet(testIDs, c.now)
			f.loadState(path)
			replay := cmd("old", testIDs[0], 1, "9", c.now().Add(time.Hour))
			assertPost(replay, 200, `{"status":"acked"}`)
			if got := f.outputKW(testIDs[0], 12, f.now()); got != 12 {
				t.Fatalf("replaying during the grace period changed power: %v", got)
			}
			c.add(time.Minute)
			if pruneOnLoad {
				f = newFleet(testIDs, c.now)
				f.loadState(path)
			} else {
				assertPost(cmd("trigger", testIDs[1], 1, "1", c.now().Add(time.Minute)), 200, `{"status":"acked"}`)
			}
			if _, found := f.results["old"]; found {
				t.Fatal("expired replay result was not pruned")
			}
			assertPost(replay, 409, `{"status":"stale_epoch"}`)
		})
	}
}
func TestFleetRestartRequiresDirectorySync(t *testing.T) {
	c := newClock()
	p := filepath.Join(t.TempDir(), "state")
	a := testIDs[0]
	f := newFleet(testIDs, c.now)
	f.loadState(p)
	until := c.now().Add(time.Minute)
	cached := cmd("cached", testIDs[1], 1, "1", until)
	if code, _ := post(t, f, cached); code != 200 {
		t.Fatal(code)
	}
	fail := true
	calls := 0
	syncDir := func(dir string) error {
		calls++
		if fail {
			return os.ErrPermission
		}
		return syncCommandStateDir(dir)
	}
	f.syncStateDir = syncDir
	x := cmd("x", a, 3, "2", until)
	y := cmd("y", a, 4, "1", until)
	if code, status := post(t, f, x); code != 500 || status != `{"status":"error"}` {
		t.Fatalf("initial sync failure: %d %s", code, status)
	}

	f = newFleet(testIDs, c.now)
	f.syncStateDir = syncDir
	f.loadState(p)
	for _, body := range []string{x, cached, y, x} {
		if code, status := post(t, f, body); code != 500 || status != `{"status":"error"}` {
			t.Fatalf("restart with failing directory sync: %d %s after %d sync attempts", code, status, calls)
		}
	}
	if got := f.outputKW(a, 12, f.now()); got != 10 {
		t.Fatalf("loaded restriction changed while pending: %v kW", got)
	}
	fail = false
	for _, body := range []string{x, cached, x} {
		if code, status := post(t, f, body); code != 200 || status != `{"status":"acked"}` {
			t.Fatalf("replay after directory sync: %d %s", code, status)
		}
	}
	if got := f.outputKW(a, 12, f.now()); got != 10 || f.counts["acked"] != 0 || calls != 6 {
		t.Fatalf("replay changed power or recorded a new command: power=%v acked=%d sync attempts=%d", got, f.counts["acked"], calls)
	}
	if code, _ := post(t, f, y); code != 200 {
		t.Fatalf("new command after recovery: %d", code)
	}
}

func TestFleetPendingResultExpiresBeforeFirstRetry(t *testing.T) {
	c := newClock()
	f := newFleet(testIDs, c.now)
	f.loadState(filepath.Join(t.TempDir(), "state"))
	f.syncStateDir = func(string) error { return os.ErrPermission }
	validUntil := c.now().Add(time.Minute)
	if code, body := post(t, f, cmd("id", testIDs[0], 4, "2", validUntil)); code != http.StatusInternalServerError {
		t.Fatalf("pending sync got %d %s, want 500", code, body)
	}

	c.add(time.Hour + time.Minute)
	f.syncStateDir = syncCommandStateDir
	if code, body := post(t, f, cmd("id", testIDs[0], 3, "1", c.now().Add(time.Minute))); code != http.StatusConflict {
		t.Fatalf("expired ID with stale epoch got %d %s, want 409", code, body)
	}
}
