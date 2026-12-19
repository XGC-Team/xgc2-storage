package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/XGC-Team/xgc2-storage/api"
)

func TestOnlineBackupConsistentRestoreNoOverwrite(t *testing.T) {
	s, _, ctx := setup(t)
	read := snapshot(t, s, ctx, "a")
	commit, err := s.Batch(ctx, api.BatchRequest{
		Scope:     testScope,
		Expected:  read.Token,
		RequestID: "online-backup-source",
		Mutations: []api.Mutation{mutation("state", "a", "0", `{"name":"wal-committed"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(dir, "online-snapshot.db")
	receipt, err := s.OnlineBackup(ctx, destination, OnlineBackupOptions{PagesPerStep: 64, StepSleep: -1})
	if err != nil {
		t.Fatal(err)
	}
	if receipt.DatabaseID != commit.Token.DatabaseID {
		t.Fatalf("database_id = %q, want %q", receipt.DatabaseID, commit.Token.DatabaseID)
	}
	if receipt.Steps < 1 {
		t.Fatalf("steps = %d, want >= 1", receipt.Steps)
	}
	if receipt.Method != onlineBackupMethodName {
		t.Fatalf("method = %q, want %q", receipt.Method, onlineBackupMethodName)
	}
	if _, err := s.OnlineBackup(ctx, filepath.Join(dir, "second.db"), OnlineBackupOptions{}); err != nil {
		t.Fatalf("second independent online backup: %v", err)
	}
	if _, err := s.OnlineBackup(ctx, destination, OnlineBackupOptions{}); err == nil {
		t.Fatal("online backup overwrote existing destination")
	}

	restored, err := Open(ctx, Config{Path: destination, Manifest: manifest()})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	saved := snapshot(t, restored, ctx, "a")
	if string(saved.Results[0].Records[0].Data) != `{"name":"wal-committed"}` {
		t.Fatalf("lost committed WAL data: %s", saved.Results[0].Records[0].Data)
	}
	if err := restored.Integrity(ctx); err != nil {
		t.Fatal(err)
	}
	original, err := restored.Receipt(ctx, api.ReceiptRequest{Scope: testScope, RequestID: "online-backup-source"})
	if err != nil || original.Digest != commit.Digest {
		t.Fatalf("restored receipt = %v, err = %v", original, err)
	}
}

func TestOnlineBackupLowWriteLatencyUnderConcurrentWrites(t *testing.T) {
	s, _, ctx := setup(t)
	// Seed ~6 MiB of records so stepped online backup spans dozens of bounded steps.
	payload := strings.Repeat("x", 16*1024)
	if err := s.Write(ctx, Relaxed, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS _online_bench (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)"); err != nil {
			return err
		}
		stmt, err := tx.PrepareContext(ctx, "INSERT INTO _online_bench(body) VALUES (?)")
		if err != nil {
			return err
		}
		defer stmt.Close()
		for i := 0; i < 384; i++ {
			if _, err := stmt.ExecContext(ctx, payload); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Checkpoint the seed payload so background maintenance does not flush the
	// 6 MiB seed WAL onto the writer channel during the latency measurement window.
	if err := s.Write(ctx, Durable, func(ctx context.Context, tx *sql.Tx) error {
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	wctx, wrelease, err := s.admit(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	_, cpErr := s.writer.ExecContext(wctx, "PRAGMA wal_checkpoint(TRUNCATE)")
	wrelease()
	if cpErr != nil {
		t.Fatal(cpErr)
	}
	// Also commit an ordinary API record to check snapshot consistency.
	read := snapshot(t, s, ctx, "anchor")
	if _, err := s.Batch(ctx, api.BatchRequest{
		Scope:     testScope,
		Expected:  read.Token,
		RequestID: "pre-online-anchor",
		Mutations: []api.Mutation{mutation("state", "anchor", "0", `{"name":"before-backup"}`)},
	}); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(dir, "concurrent.db")

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var latencies []time.Duration
	var writeErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		small := strings.Repeat("w", 512)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			t0 := time.Now()
			err := s.Write(ctx, Relaxed, func(ctx context.Context, tx *sql.Tx) error {
				_, err := tx.ExecContext(ctx, "INSERT INTO _online_bench(body) VALUES (?)", fmt.Sprintf("%d-%s", i, small))
				return err
			})
			dt := time.Since(t0)
			mu.Lock()
			if err != nil && writeErr == nil {
				writeErr = err
			}
			latencies = append(latencies, dt)
			mu.Unlock()
			if err != nil {
				return
			}
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()

	// Let concurrent writer warm up before starting online backup.
	time.Sleep(25 * time.Millisecond)
	backupStart := time.Now()
	receipt, err := s.OnlineBackup(ctx, destination, OnlineBackupOptions{
		PagesPerStep: 32,
		StepSleep:    time.Millisecond,
	})
	backupWall := time.Since(backupStart)
	close(stop)
	wg.Wait()

	if err != nil {
		t.Fatalf("OnlineBackup failed: %v", err)
	}
	if writeErr != nil {
		t.Fatalf("concurrent writer failed during OnlineBackup: %v", writeErr)
	}
	if receipt.Steps < 20 {
		t.Fatalf("expected multi-step backup (>=20 steps), got %d", receipt.Steps)
	}

	slices.Sort(latencies)
	if len(latencies) < 10 {
		t.Fatalf("expected concurrent writes during backup, got only %d", len(latencies))
	}
	p50 := latencies[len(latencies)*50/100]
	p95 := latencies[len(latencies)*95/100]
	p99 := latencies[min(len(latencies)-1, len(latencies)*99/100)]
	maxLat := latencies[len(latencies)-1]
	t.Logf("OnlineBackup wall=%v steps=%d bytes=%d writes=%d p50=%v p95=%v p99=%v max=%v",
		backupWall, receipt.Steps, receipt.Bytes, len(latencies), p50, p95, p99, maxLat)
	if p99 >= 10*time.Millisecond {
		t.Fatalf("concurrent write p99 latency = %v, want < 10ms (max=%v)", p99, maxLat)
	}

	// Verify restored snapshot opens cleanly and passes PRAGMA integrity_check.
	raw, err := sql.Open("sqlite", destination+"?mode=ro&immutable=1")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	var ic string
	if err := raw.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&ic); err != nil || ic != "ok" {
		t.Fatalf("integrity_check = %q, err = %v", ic, err)
	}
	var dbID string
	if err := raw.QueryRowContext(ctx, "SELECT database_id FROM storage_meta WHERE id=1").Scan(&dbID); err != nil || dbID != receipt.DatabaseID {
		t.Fatalf("restored database_id = %q, want %q (err=%v)", dbID, receipt.DatabaseID, err)
	}
	var rowCount int
	if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM _online_bench").Scan(&rowCount); err != nil || rowCount < 384 {
		t.Fatalf("restored _online_bench count = %d, want >= 384 (err=%v)", rowCount, err)
	}
}

func TestOnlineBackupCancellationCleansTempAndLeavesNoOutput(t *testing.T) {
	s, _, ctx := setup(t)
	payload := strings.Repeat("c", 8*1024)
	if err := s.Write(ctx, Relaxed, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS _cancel_seed (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)"); err != nil {
			return err
		}
		for i := 0; i < 200; i++ {
			if _, err := tx.ExecContext(ctx, "INSERT INTO _cancel_seed(body) VALUES (?)", payload); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(dir, "cancelled.db")
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stepsSeen := 0
	_, err := s.OnlineBackup(callCtx, destination, OnlineBackupOptions{
		PagesPerStep: 16,
		StepSleep:    time.Millisecond,
		OnStep: func(steps int) error {
			stepsSeen = steps
			if steps >= 2 {
				cancel()
			}
			return nil
		},
	})
	var apiErr *api.Error
	if !errors.As(err, &apiErr) || apiErr.Code != "cancelled" {
		t.Fatalf("expected cancelled api.Error, got %v (stepsSeen=%d)", err, stepsSeen)
	}
	if stepsSeen < 2 {
		t.Fatalf("expected at least 2 bounded steps before cancel, got %d", stepsSeen)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("cancelled online backup left files behind: %v", entries)
	}
}

func TestOnlineBackupRejectsInvalidPathAndNonPrivateDir(t *testing.T) {
	s, _, ctx := setup(t)
	if _, err := s.OnlineBackup(ctx, "relative.db", OnlineBackupOptions{}); err == nil {
		t.Fatal("accepted relative destination")
	}
	if _, err := s.OnlineBackup(ctx, "/tmp/not-a-db.txt", OnlineBackupOptions{}); err == nil {
		t.Fatal("accepted non-.db destination")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := s.OnlineBackup(ctx, filepath.Join(dir, "bad.db"), OnlineBackupOptions{}); err == nil {
		t.Fatal("accepted non-0700 directory")
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.OnlineBackup(ctx, filepath.Join(dir, "neg.db"), OnlineBackupOptions{PagesPerStep: -5}); err == nil {
		t.Fatal("accepted negative PagesPerStep")
	}
}
