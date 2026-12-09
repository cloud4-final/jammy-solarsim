package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

type batchReceipt struct {
	BatchID   string `json:"batch_id"`
	Accepted  int    `json:"accepted"`
	Rejected  int    `json:"rejected"`
	Duplicate bool   `json:"duplicate"`
}

type batchAttempt struct {
	BatchID          string        `json:"batch_id"`
	SendStartedAt    time.Time     `json:"send_started_at"`
	TargetIndex      int           `json:"target_index"`
	Measured         bool          `json:"measured"`
	HTTPStatus       int           `json:"http_status"`
	TransportFailure string        `json:"transport_failure,omitempty"`
	Receipt          *batchReceipt `json:"receipt,omitempty"`
}

// Use categories because network errors can contain credentials and URLs.
func (a *batchAttempt) recordTransportFailure(err error) {
	var timeout net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		a.TransportFailure = "timeout"
	case errors.Is(err, context.Canceled):
		a.TransportFailure = "canceled"
	default:
		a.TransportFailure = "transport_error"
	}
}

// Capture body transport errors independently of JSON decoding errors.
type attemptResponseBody struct {
	io.Reader
	err error
}

func (r *attemptResponseBody) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if r.err == nil && err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

type batchAttemptLog struct {
	file    *os.File
	encoder *json.Encoder
	mu      sync.Mutex
	err     error
}

func openBatchAttemptLog(path string) (*batchAttemptLog, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return nil, fmt.Errorf("open batch attempts JSONL: %w", err)
	}
	return &batchAttemptLog{file: f, encoder: json.NewEncoder(f)}, nil
}

func (l *batchAttemptLog) write(a batchAttempt) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err == nil {
		if err := l.encoder.Encode(a); err != nil {
			l.err = fmt.Errorf("write batch attempts JSONL: %w", err)
		}
	}
	return l.err
}

// Called after all producers have stopped. Lines are written without a
// userspace buffer, and Sync reports failures flushing to storage.
func (l *batchAttemptLog) close() error {
	syncErr := l.file.Sync()
	closeErr := l.file.Close()
	if syncErr != nil {
		syncErr = fmt.Errorf("flush batch attempts JSONL: %w", syncErr)
	}
	if closeErr != nil {
		closeErr = fmt.Errorf("close batch attempts JSONL: %w", closeErr)
	}
	return errors.Join(syncErr, closeErr)
}
