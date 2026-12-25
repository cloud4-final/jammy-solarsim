package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"
)

func listenFleet(raw string) ([]net.Listener, error) {
	var listeners []net.Listener
	for _, address := range strings.Split(raw, ",") {
		address = strings.TrimSpace(address)
		var ln net.Listener
		var err error
		if address == "" {
			err = fmt.Errorf("empty -listen address")
		} else {
			ln, err = net.Listen("tcp", address)
		}
		if err != nil {
			for _, opened := range listeners {
				_ = opened.Close()
			}
			return nil, err
		}
		listeners = append(listeners, ln)
	}
	return listeners, nil
}

func runFleet(ctx context.Context, cfg fleetConfig) error {
	var src solarTelemetry
	var err error
	if !cfg.resourcesOnly {
		src, err = newFleetTelemetry(cfg)
		if err != nil {
			return err
		}
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := validateFleetTargets(cfg); err != nil {
		return err
	}
	var zw *zstd.Encoder
	if cfg.compress == "zstd" {
		zw, err = zstd.NewWriter(nil)
		if err != nil {
			return err
		}
		defer zw.Close()
	}
	f := newFleet(cfg.ids, time.Now)
	if !cfg.resourcesOnly {
		f.configure(cfg.commandConfig, src.plants)
		if err := f.loadState(cfg.stateFile); err != nil {
			return err
		}
	}
	f.sender = newFleetSender(cfg, f.now)
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	sendWire := func(ctx context.Context, target string, wire []byte) sendResult {
		return sendFleetBatch(ctx, client, target, cfg.compress, wire)
	}
	if cfg.retrySpoolDir != "" {
		spool, records, err := openFleetSpool(cfg)
		if err != nil {
			return fmt.Errorf("open fleet retry spool: %w", err)
		}
		defer spool.lock.Close()
		f.sender.attachSpool(spool, records, sendWire)
	}
	var serveErr chan error
	if !cfg.resourcesOnly {
		listeners, err := listenFleet(cfg.listen)
		if err != nil {
			return err
		}
		srv := &http.Server{Handler: newFleetMux(f, cfg.commands), ReadHeaderTimeout: 5 * time.Second}
		serveErr = make(chan error, len(listeners))
		for _, ln := range listeners {
			go func() { serveErr <- srv.Serve(ln) }()
		}
		defer func() {
			for _, ln := range listeners {
				_ = ln.Close()
			}
		}()
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(sctx)
		}()
	}
	sendCtx, cancelSends := context.WithCancel(context.Background())
	defer func() {
		f.sender.shutdown(cfg.sendTimeout, cancelSends)
		client.CloseIdleConnections()
	}()
	f.sender.resumePending(sendCtx)
	nonce := randHex(4)
	var seq uint64
	tick := time.NewTicker(cfg.interval)
	defer tick.Stop()
	var probes <-chan time.Time
	if len(cfg.fallback) > 0 {
		probeTicker := time.NewTicker(cfg.probeInterval)
		defer probeTicker.Stop()
		probes = probeTicker.C
	}
	var probeWire []byte
	emit := func() error {
		seq++
		batch, err := buildFleetBatch(f, src, cfg, nonce, seq, f.now())
		if err != nil {
			return err
		}
		if len(batch.Events) == 0 {
			return nil
		}
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(batch)
		if err != nil {
			return err
		}
		wire := raw
		if zw != nil {
			wire = zw.EncodeAll(raw, nil)
		}
		if f.sender.spool != nil {
			queued, err := f.sender.stagePending(sendCtx, batch.BatchId, wire, sendWire)
			if err != nil {
				return err
			}
			if queued {
				f.sender.recordBytes(len(raw), len(wire))
			}
			return nil
		}
		f.sender.recordBytes(len(raw), len(wire))
		probeWire = wire
		f.sender.tick(sendCtx, batch.BatchId, func(ctx context.Context, target string) sendResult {
			return sendWire(ctx, target, wire)
		})
		return nil
	}
	if err := emit(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-serveErr:
			return err
		case err := <-f.sender.spoolErrors:
			return err
		case <-tick.C:
			if err := emit(); err != nil {
				return err
			}
		case <-probes:
			if f.sender.activeSet() == "fallback" {
				// Reuse an issued batch so a probe never creates a metering ID.
				wire := probeWire
				if f.sender.spool != nil {
					wire = f.sender.latestSpooledWire()
				}
				if len(wire) == 0 {
					continue
				}
				f.sender.probe(sendCtx, func(ctx context.Context, target string) sendResult {
					return sendWire(ctx, target, wire)
				})
			}
		}
	}
}
