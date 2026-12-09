package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

func TestBulkAttemptJSONL(t *testing.T) {
	for _, mode := range []string{"rate", "plant"} {
		t.Run(mode, func(t *testing.T) {
			type response struct {
				status, target int
			}
			var received sync.Map
			newTarget := func(target, status int) string {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					raw, err := io.ReadAll(r.Body)
					var batch pb.EventBatch
					if err != nil || proto.Unmarshal(raw, &batch) != nil || batch.BatchId == "" {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					received.Store(batch.BatchId, response{status, target})
					w.WriteHeader(status)
					if status == http.StatusAccepted {
						fmt.Fprintf(w, `{"batch_id":%q,"accepted":0,"rejected":1,"duplicate":false}`, batch.BatchId)
					}
				}))
				t.Cleanup(server.Close)
				return strings.Replace(server.URL, "://", "://user:secret@", 1)
			}
			targets := newTarget(1, 202) + "," + newTarget(2, 503)
			path := filepath.Join(t.TempDir(), "attempts.jsonl")
			if err := os.WriteFile(path, []byte("{}\n"), 0600); err != nil {
				t.Fatal(err)
			}
			args := []string{"-mode=" + mode, "-targets=" + targets, "-warmup=100ms", "-duration=180ms", "-events-per-batch=1", "-max-in-flight=4"}
			if mode == "rate" {
				args = append(args, "-events-s=100")
				t.Setenv("SOLARSIM_BATCH_ATTEMPTS_JSONL", path)
			} else {
				args = append(args, "-plants=2", "-interval=10ms", "-batch-attempts-jsonl="+path)
			}
			started := time.Now()
			if out, err := runBulkAttemptCLI(t, args...); err != nil {
				t.Fatalf("bulk CLI: %v: %s", err, out)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(data), "secret") || !strings.HasPrefix(string(data), "{}\n") || !strings.HasSuffix(string(data), "\n") {
				t.Fatalf("expected appended, credential-free JSONL: %s", data)
			}
			phases := map[bool]bool{}
			targetsSeen := map[int]bool{}
			for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n")[1:] {
				var row struct {
					ID       string    `json:"batch_id"`
					Started  time.Time `json:"send_started_at"`
					Target   int       `json:"target_index"`
					Status   int       `json:"http_status"`
					Measured bool      `json:"measured"`
					Failure  string    `json:"transport_failure"`
					Receipt  *struct {
						Accepted  *int  `json:"accepted"`
						Rejected  *int  `json:"rejected"`
						Duplicate *bool `json:"duplicate"`
					} `json:"receipt"`
				}
				if err := json.Unmarshal([]byte(line), &row); err != nil {
					t.Fatal(err)
				}
				got, ok := received.LoadAndDelete(row.ID)
				if !ok || got != (response{row.Status, row.Target}) || row.Failure != "" || row.Started.Location() != time.UTC || row.Started.Before(started) || row.Started.After(time.Now()) {
					t.Fatalf("attempt does not match received request: %s", line)
				}
				if row.Status == 202 {
					r := row.Receipt
					if r == nil || r.Accepted == nil || *r.Accepted != 0 || r.Rejected == nil || *r.Rejected != 1 || r.Duplicate == nil || *r.Duplicate {
						t.Fatalf("wrong receipt: %s", line)
					}
				} else if row.Receipt != nil {
					t.Fatalf("unexpected receipt: %s", line)
				}
				phases[row.Measured], targetsSeen[row.Target] = true, true
			}
			received.Range(func(key, _ any) bool { t.Errorf("missing attempt for %v", key); return false })
			if len(phases) != 2 || len(targetsSeen) != 2 {
				t.Fatalf("missing phase or target: phases=%v targets=%v", phases, targetsSeen)
			}
		})
	}
}

func TestBulkAttemptJSONLOpenFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "attempts.jsonl")
	out, err := runBulkAttemptCLI(t, "-mode=plant", "-targets=http://127.0.0.1:1", "-duration=10ms", "-warmup=0", "-batch-attempts-jsonl="+path)
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 1 || !strings.Contains(string(out), "open batch attempts JSONL") {
		t.Fatalf("expected open failure, got %v: %s", err, out)
	}
}

func TestBulkAttemptJSONLDryRunDoesNotOpenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attempts.jsonl")
	out, err := runBulkAttemptCLI(t, "-mode=plant", "-dry-run", "-dry-run-batches=1", "-batch-attempts-jsonl="+path)
	if err != nil {
		t.Fatalf("dry run: %v: %s", err, out)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected no attempt file, stat error: %v", err)
	}
}

func TestBulkAttemptTransportFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		failure string
	}{
		{"before_headers", 0, "timeout"},
		{"after_headers", 202, "timeout"},
		{"canceled", 0, "canceled"},
		{"unreachable", 0, "transport_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status != 0 {
					w.WriteHeader(tc.status)
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			}))
			defer server.Close()
			if tc.name == "unreachable" {
				server.Close()
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.name == "canceled" {
				cancel()
			}
			client := server.Client()
			client.Timeout = 250 * time.Millisecond
			attempt := batchAttempt{}
			sendBatch(ctx, client, server.URL, "test-id", "none", 0, nil, &attempt)
			if attempt.HTTPStatus != tc.status || attempt.TransportFailure != tc.failure || attempt.Receipt != nil {
				t.Fatalf("unexpected attempt: %+v", attempt)
			}
		})
	}
}

func TestBulkAttemptLogPropagatesWriteAndFlushFailures(t *testing.T) {
	log, err := openBatchAttemptLog(filepath.Join(t.TempDir(), "attempts.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if err := log.file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := log.write(batchAttempt{}); err == nil || !strings.Contains(err.Error(), "write batch attempts JSONL") {
		t.Fatalf("expected a write failure, got %v", err)
	}
	if err := log.close(); err == nil || !strings.Contains(err.Error(), "flush batch attempts JSONL") {
		t.Fatalf("expected a flush failure, got %v", err)
	}
}

func runBulkAttemptCLI(t *testing.T, args ...string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	return bulkCLI(ctx, args...).CombinedOutput()
}
