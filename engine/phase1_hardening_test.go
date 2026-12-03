package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/XGC-Team/xgc2-storage/api"
)

// H12: A reader pinning WAL past MaxWALBytes blocks PASSIVE/TRUNCATE with err==nil
// and Busy!=0. Once that reader exits with zero intervening successful writes,
// maintenance must re-arm bounded retries until truncation restores write admission,
// and then go completely idle again.
func TestHeldReaderPastMaxWALRecoversAfterIdleRelease(t *testing.T) {
	retryAfter(t, 80*time.Millisecond)
	s, _ := maintained(t, func(c *Config) {
		c.CheckpointDelay = 40 * time.Millisecond
		c.CheckpointBytes = 64 << 10
		c.MaxWALBytes = 1 << 20
		c.MaxDBBytes = 64 << 20
		c.Manifest.Namespaces[0].Collections[1].MaxRecordBytes = 64 << 10
		c.Manifest.Namespaces[0].Collections[1].MaxBytes = 8 << 20
	})
	// Hold a read transaction open to pin the WAL checkpoint watermark.
	readerReady := make(chan struct{})
	releaseReader := make(chan struct{})
	readerDone := make(chan error, 1)
	go func() {
		readerDone <- s.Read(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
			var n int
			if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM scopes").Scan(&n); err != nil {
				return err
			}
			close(readerReady)
			<-releaseReader
			return nil
		})
	}()
	<-readerReady

	// Write enough payload while reader is held to cross MaxWALBytes.
	pad := fmt.Sprintf(`{"padding":"%0*d"}`, 32<<10, 0)
	hitWatermark := false
	for i := 0; i < 64; i++ {
		ctx := budget(t)
		snap, err := s.Snapshot(ctx, api.SnapshotRequest{Scope: testScope, Queries: []api.Query{{Collection: "events", Keys: []string{"probe"}}}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Batch(ctx, api.BatchRequest{
			Scope:    testScope,
			Expected: snap.Token,
			Mutations: []api.Mutation{
				mutation("events", fmt.Sprintf("wal-%03d", i), "0", pad),
			},
		})
		if err != nil {
			if code(err) == "resource_exhausted" {
				hitWatermark = true
				break
			}
			t.Fatalf("unexpected error while filling WAL: %v", err)
		}
	}
	if !hitWatermark {
		t.Fatal("expected write admission to refuse once WAL reached MaxWALBytes")
	}
	// Let maintenance attempt at least one busy checkpoint while reader is still held.
	waitFor(t, "busy checkpoint attempt under held reader", 3*time.Second, func() bool {
		st, _ := s.Stats()
		return st.Checkpoints >= 1
	})

	// Release the pinned reader with NO intervening write: maintenance must
	// re-arm, truncate the WAL below MaxWALBytes, and restore write admission.
	close(releaseReader)
	if err := <-readerDone; err != nil {
		t.Fatalf("reader failed: %v", err)
	}
	waitFor(t, "WAL truncation below MaxWALBytes without intervening write", 5*time.Second, func() bool {
		st, _ := s.Stats()
		return st.WALBytes < 1<<20
	})
	commitOne(t, s, "after-recovery", false)

	// Once recovered and settled, idle database must perform zero background work.
	waitFor(t, "settled post-recovery checkpoint", 3*time.Second, func() bool {
		st, _ := s.Stats()
		return !st.CheckpointPending && !st.CheckpointRunning
	})
	quiet, _ := s.Stats()
	time.Sleep(350 * time.Millisecond)
	idle, _ := s.Stats()
	if idle.Checkpoints != quiet.Checkpoints {
		t.Fatalf("expected idle database after recovery, checkpoints grew %d -> %d", quiet.Checkpoints, idle.Checkpoints)
	}
}

// BS7: PruneExpiredReceipts rolls back cleanly with zero relaxed commits when
// no rows expire (including trailing batch after an exact multiple of 256).
func TestPruneExpiredReceiptsSkipsEmptyRelaxedCommit(t *testing.T) {
	s, _ := maintained(t, func(c *Config) {
		c.CheckpointDelay = time.Hour
	})
	before, _ := s.Stats()
	n, err := s.PruneExpiredReceipts(budget(t), time.Now().Add(-time.Second), 256)
	if err != nil || n != 0 {
		t.Fatalf("empty prune: n=%d err=%v", n, err)
	}
	after, _ := s.Stats()
	if after.CommitsRelaxed != before.CommitsRelaxed {
		t.Fatalf("empty prune committed a relaxed transaction: %d -> %d", before.CommitsRelaxed, after.CommitsRelaxed)
	}
	// Verify nextExpiry distinguishes empty table (ok=false, err=nil) from valid rows.
	if _, ok, err := s.nextExpiry(budget(t)); err != nil || ok {
		t.Fatalf("expected empty nextExpiry (ok=false, err=nil), got ok=%v err=%v", ok, err)
	}
}

// H7: Paged scalar-equality HeaderIndex returns ordered pages with zero payload
// reads and rejects corrupt header tuples with data_loss.
func TestPagedRecordHeadersPreserveZeroPayloadReads(t *testing.T) {
	declarations := manifest()
	declarations.Namespaces[0].Collections[1].Indexes = []api.Index{
		{ID: "by_kind", Fields: []string{"app", "kind"}},
		{ID: "by_meta", Fields: []string{"id", "revision", "size", "updatedAt"}},
	}
	declarations.Namespaces[0].Collections[1].MaxRecordBytes = 256 << 10
	declarations.Namespaces[0].Collections[1].MaxBytes = 8 << 20
	config := Config{Path: filepath.Join(t.TempDir(), "paged_headers.db"), Create: true, Manifest: declarations}
	if err := os.Chmod(filepath.Dir(config.Path), 0700); err != nil {
		t.Fatal(err)
	}
	store, err := Open(budget(t), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	read, err := store.Snapshot(budget(t), api.SnapshotRequest{Scope: testScope, Queries: []api.Query{{Collection: "events", Keys: []string{"k1"}}}})
	if err != nil {
		t.Fatal(err)
	}
	padding := strings.Repeat("x", 32<<10)
	var mutations []api.Mutation
	for i := 1; i <= 5; i++ {
		body, _ := json.Marshal(map[string]any{
			"app":       "lichtblick",
			"kind":      "layouts",
			"id":        fmt.Sprintf("doc-%d", i),
			"revision":  i * 10,
			"size":      len(padding),
			"updatedAt": "2026-12-02T00:00:00Z",
			"data":      padding,
		})
		mutations = append(mutations, api.Mutation{
			Collection:      "events",
			Key:             fmt.Sprintf("lichtblick/layouts/doc-%d", i),
			ExpectedVersion: "0",
			Data:            body,
		})
	}
	committed, err := store.Batch(budget(t), api.BatchRequest{Scope: testScope, Expected: read.Token, Mutations: mutations})
	if err != nil {
		t.Fatal(err)
	}

	// Verify EXPLAIN QUERY PLAN uses lookups_by_key for the header join.
	err = store.Read(budget(t), func(ctx context.Context, tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, "EXPLAIN QUERY PLAN "+pagedRecordHeadersQuery(),
			"by_meta", ScopeID(testScope), "events", "by_kind", `["lichtblick","layouts"]`, "", 3)
		if err != nil {
			return err
		}
		defer rows.Close()
		sawHeaderIdx := false
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				return err
			}
			if strings.Contains(detail, "lookups_by_key") {
				sawHeaderIdx = true
			}
		}
		if !sawHeaderIdx {
			t.Fatal("pagedRecordHeadersQuery did not use lookups_by_key")
		}
		return rows.Err()
	})
	if err != nil {
		t.Fatal(err)
	}

	before, _ := store.Stats()
	eq := []json.RawMessage{json.RawMessage(`"lichtblick"`), json.RawMessage(`"layouts"`)}
	var gotKeys []string
	afterCursor := ""
	for {
		res, err := store.Snapshot(budget(t), api.SnapshotRequest{
			Scope: testScope,
			At:    &committed.Token,
			Queries: []api.Query{{
				Collection:  "events",
				Index:       "by_kind",
				Equal:       eq,
				After:       afterCursor,
				Limit:       2,
				HeaderIndex: "by_meta",
			}},
		})
		if err != nil {
			t.Fatalf("paged header query failed: %v", err)
		}
		page := res.Results[0]
		for _, rec := range page.Records {
			if len(rec.Data) != 0 || rec.Header == nil || rec.Header.Index != "by_meta" || len(rec.Header.Tuple) == 0 {
				t.Fatalf("invalid paged header record: %+v", rec)
			}
			gotKeys = append(gotKeys, rec.Key)
		}
		if page.NextAfter == "" {
			break
		}
		afterCursor = page.NextAfter
	}
	if len(gotKeys) != 5 {
		t.Fatalf("expected 5 paged header keys, got %v", gotKeys)
	}
	after, _ := store.Stats()
	if after.SnapshotPayloadReads != before.SnapshotPayloadReads || after.SnapshotPayloadBytes != before.SnapshotPayloadBytes {
		t.Fatalf("paged header read touched payload: reads %d->%d bytes %d->%d",
			before.SnapshotPayloadReads, after.SnapshotPayloadReads, before.SnapshotPayloadBytes, after.SnapshotPayloadBytes)
	}
	if after.SnapshotHeaderReads-before.SnapshotHeaderReads != 5 {
		t.Fatalf("expected 5 header reads, got %d", after.SnapshotHeaderReads-before.SnapshotHeaderReads)
	}
	// Reject IncludeDeleted on paged header queries.
	if _, err := store.Snapshot(budget(t), api.SnapshotRequest{
		Scope: testScope,
		Queries: []api.Query{{
			Collection:     "events",
			Index:          "by_kind",
			Equal:          eq,
			IncludeDeleted: true,
			HeaderIndex:    "by_meta",
		}},
	}); code(err) != "invalid_argument" {
		t.Fatalf("expected invalid_argument for IncludeDeleted paged header query, got %v", err)
	}

	// H7 finding #8: inject a corrupt duplicate header lookup row on the first
	// key and prove limit=1 rejects it with data_loss instead of treating it as
	// lookahead.
	if err := store.Write(budget(t), Durable, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO lookups VALUES(?,?,?,?,?,NULL)`,
			ScopeID(testScope), "events", "by_meta", `["doc-1",{"number":"999"},{"number":"100"},"2026-12-02T00:00:00Z"]`, "lichtblick/layouts/doc-1")
		return err
	}); err != nil {
		t.Fatalf("inject duplicate lookup: %v", err)
	}
	if _, err := store.Snapshot(budget(t), api.SnapshotRequest{
		Scope: testScope,
		Queries: []api.Query{{
			Collection:  "events",
			Index:       "by_kind",
			Equal:       eq,
			Limit:       1,
			HeaderIndex: "by_meta",
		}},
	}); code(err) != "data_loss" {
		t.Fatalf("expected data_loss on duplicate lookup at limit=1, got %v", err)
	}
}

// H12 finding #6: A small write arming a 1-hour CheckpointDelay must never
// block a shorter retry backoff timer when a pinned reader stalls reclamation.
func TestCheckpointBackoffReplacesLongerDelayTimer(t *testing.T) {
	retryAfter(t, 60*time.Millisecond)
	s, _ := maintained(t, func(c *Config) {
		c.CheckpointDelay = time.Hour
		c.CheckpointBytes = 64 << 10
		c.MaxWALBytes = 1 << 20
		c.MaxDBBytes = 64 << 20
		c.Manifest.Namespaces[0].Collections[1].MaxRecordBytes = 64 << 10
		c.Manifest.Namespaces[0].Collections[1].MaxBytes = 8 << 20
	})
	// Arm the 1-hour CheckpointDelay timer with a tiny commit.
	commitOne(t, s, "tiny-arm", false)

	readerReady := make(chan struct{})
	releaseReader := make(chan struct{})
	readerDone := make(chan error, 1)
	go func() {
		readerDone <- s.Read(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
			var n int
			if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM scopes").Scan(&n); err != nil {
				return err
			}
			close(readerReady)
			<-releaseReader
			return nil
		})
	}()
	<-readerReady

	pad := fmt.Sprintf(`{"padding":"%0*d"}`, 32<<10, 0)
	hitWatermark := false
	for i := 0; i < 64; i++ {
		ctx := budget(t)
		snap, err := s.Snapshot(ctx, api.SnapshotRequest{Scope: testScope, Queries: []api.Query{{Collection: "events", Keys: []string{"probe"}}}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Batch(ctx, api.BatchRequest{
			Scope:    testScope,
			Expected: snap.Token,
			Mutations: []api.Mutation{
				mutation("events", fmt.Sprintf("wal-long-%03d", i), "0", pad),
			},
		})
		if err != nil {
			if code(err) == "resource_exhausted" {
				hitWatermark = true
				break
			}
			t.Fatalf("unexpected error while filling WAL: %v", err)
		}
	}
	if !hitWatermark {
		t.Fatal("expected WAL watermark refusal")
	}
	waitFor(t, "busy checkpoint while pinned", 3*time.Second, func() bool {
		st, _ := s.Stats()
		return st.Checkpoints >= 1
	})
	// Re-arm a tiny write wouldn't succeed; release reader with NO new write and
	// prove the short backoff replaced the 1-hour timer.
	close(releaseReader)
	if err := <-readerDone; err != nil {
		t.Fatal(err)
	}
	waitFor(t, "WAL recovery despite 1h CheckpointDelay", 4*time.Second, func() bool {
		st, _ := s.Stats()
		return st.WALBytes < 1<<20
	})
	commitOne(t, s, "post-1h-recovery", false)
}

// H12 finding #6: An incomplete startup TRUNCATE checkpoint (pinned by an
// external reader) must seed background checkpoint maintenance without needing
// any subsequent write.
func TestOpenIncompleteCheckpointSeedsMaintenance(t *testing.T) {
	retryAfter(t, 60*time.Millisecond)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "startup_cp.db")
	cfg := Config{Path: path, Create: true, Manifest: manifest(), CheckpointDelay: time.Hour}
	s1, err := Open(budget(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	commitOne(t, s1, "seed", false)
	// Hold an external read-only SQLite transaction so Close and reopen's
	// initial TRUNCATE see Busy != 0 and leave WAL frames uncheckpointed.
	extDB, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer extDB.Close()
	extTx, err := extDB.BeginTx(budget(t), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var dummy int
	if err := extTx.QueryRowContext(budget(t), "SELECT count(*) FROM scopes").Scan(&dummy); err != nil {
		_ = extTx.Rollback()
		t.Fatal(err)
	}
	commitOne(t, s1, "uncheckpointed-wal", false)
	if err := s1.Close(); err != nil {
		_ = extTx.Rollback()
		t.Fatal(err)
	}
	cfg.Create = false
	s2, err := Open(budget(t), cfg)
	if err != nil {
		_ = extTx.Rollback()
		t.Fatal(err)
	}
	defer s2.Close()
	// Release the external reader with ZERO subsequent writes on s2.
	if err := extTx.Rollback(); err != nil {
		t.Fatal(err)
	}
	_ = extDB.Close()
	waitFor(t, "startup incomplete checkpoint drained without writes", 4*time.Second, func() bool {
		st, _ := s2.Stats()
		return st.Checkpoints >= 1 && !st.CheckpointPending && !st.CheckpointRunning
	})
	// Prove the uncheckpointed WAL record actually moved into the main .db file
	// by reading the main file with immutable=1 (which ignores -wal).
	immDB, err := sql.Open("sqlite", "file:"+path+"?mode=ro&immutable=1")
	if err != nil {
		t.Fatal(err)
	}
	defer immDB.Close()
	var mainCount int
	if err := immDB.QueryRowContext(budget(t), "SELECT count(*) FROM records WHERE key='uncheckpointed-wal'").Scan(&mainCount); err != nil {
		t.Fatal(err)
	}
	if mainCount != 1 {
		t.Fatalf("expected uncheckpointed WAL frame flushed into main db without writes, count=%d", mainCount)
	}
}

// BS7 finding #7: Exact 256 and 257 expired receipt boundaries commit only the
// nonempty batches and skip trailing empty relaxed commits.
func TestPruneExpiredReceiptsBoundary256And257(t *testing.T) {
	s, _ := maintained(t, func(c *Config) {
		c.CheckpointDelay = time.Hour
	})
	insertExpired := func(n int, prefix string) {
		t.Helper()
		past := time.Now().Add(-time.Hour).Unix()
		if err := s.Write(budget(t), Durable, func(ctx context.Context, tx *sql.Tx) error {
			scope := ScopeID(testScope)
			if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO scopes VALUES(?,?,0,0)", scope, testScope.Namespace); err != nil {
				return err
			}
			for i := 0; i < n; i++ {
				if _, err := tx.ExecContext(ctx, "INSERT INTO receipts VALUES(?,?,?,?,?)",
					scope, fmt.Sprintf("%s-%03d", prefix, i), "deadbeef", past-int64(i), []byte(`{}`)); err != nil {
					return err
				}
			}
			_, err := tx.ExecContext(ctx, "UPDATE scopes SET receipts=receipts+? WHERE scope=?", n, scope)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}

	insertExpired(256, "b256")
	before256, _ := s.Stats()
	if err := s.maintenance.expire(budget(t)); err != nil {
		t.Fatal(err)
	}
	after256, _ := s.Stats()
	if got := after256.CommitsRelaxed - before256.CommitsRelaxed; got != 1 {
		t.Fatalf("expected exactly 1 relaxed commit for 256 expired receipts (skipping trailing empty), got %d", got)
	}

	insertExpired(257, "b257")
	before257, _ := s.Stats()
	if err := s.maintenance.expire(budget(t)); err != nil {
		t.Fatal(err)
	}
	after257, _ := s.Stats()
	if got := after257.CommitsRelaxed - before257.CommitsRelaxed; got != 2 {
		t.Fatalf("expected exactly 2 relaxed commits for 257 expired receipts, got %d", got)
	}
}

// Findings #10 & #11: OpenOfflineVerified and CompactDatabase refuse stale
// collection signatures without mutating the DB, keep expired receipts untouched,
// and CompactDatabase runs file-backed VACUUM with post-VACUUM database_id check.
func TestCompactAndOfflineVerifiedNoPreBackupMutation(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "offline.db")
	origManifest := manifest()
	cfg := Config{Path: path, Create: true, Manifest: origManifest, CheckpointDelay: time.Hour}
	s, err := Open(budget(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	dbID := s.DatabaseID()
	commitOne(t, s, "keep", false)
	// Insert an already-expired receipt to prove offline commands do NOT start
	// background maintenance or prune unrelated state.
	past := time.Now().Add(-time.Hour).Unix()
	if err := s.Write(budget(t), Durable, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO receipts VALUES(?,?,?,?,?)", ScopeID(testScope), "exp-1", "abc", past, []byte(`{}`))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Drift the manifest by adding an index -> both OpenOfflineVerified and
	// CompactDatabase must reject without mutating collection_indexes.
	drifted := manifest()
	drifted.Namespaces[0].Collections[1].Indexes = []api.Index{{ID: "by_extra", Fields: []string{"extra"}}}
	driftCfg := Config{Path: path, Manifest: drifted}
	if _, err := OpenOfflineVerified(budget(t), driftCfg, true); code(err) != "failed_precondition" {
		t.Fatalf("expected failed_precondition for drifted OpenOfflineVerified(ro), got %v", err)
	}
	backupDir := filepath.Join(dir, "backups")
	if err := os.Mkdir(backupDir, 0700); err != nil {
		t.Fatal(err)
	}
	driftBackup := filepath.Join(backupDir, "drift.db")
	if _, err := CompactDatabase(budget(t), driftCfg, driftBackup); code(err) != "failed_precondition" {
		t.Fatalf("expected failed_precondition for drifted CompactDatabase, got %v", err)
	}
	if _, err := os.Stat(driftBackup); !os.IsNotExist(err) {
		t.Fatalf("drifted CompactDatabase must not write backup, stat err=%v", err)
	}

	// OpenOfflineVerified(readOnly=true) succeeds on matching manifest, allows
	// reads, refuses writes, and leaves the expired receipt untouched.
	validCfg := Config{Path: path, Manifest: origManifest}
	ro, err := OpenOfflineVerified(budget(t), validCfg, true)
	if err != nil {
		t.Fatalf("OpenOfflineVerified(ro): %v", err)
	}
	if err := ro.Write(budget(t), Durable, func(context.Context, *sql.Tx) error { return nil }); code(err) != "permission_denied" {
		_ = ro.Close()
		t.Fatalf("expected permission_denied on write to read-only verified store, got %v", err)
	}
	var expCount int
	if err := ro.Read(budget(t), func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, "SELECT count(*) FROM receipts WHERE request_id='exp-1'").Scan(&expCount)
	}); err != nil || expCount != 1 {
		_ = ro.Close()
		t.Fatalf("expected expired receipt untouched under read-only open: count=%d err=%v", expCount, err)
	}
	if err := ro.Close(); err != nil {
		t.Fatal(err)
	}

	// Refused existing backup destination fails before compaction.
	existingBackup := filepath.Join(backupDir, "exists.db")
	if err := os.WriteFile(existingBackup, []byte("occupied"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := CompactDatabase(budget(t), validCfg, existingBackup); err == nil {
		t.Fatal("expected CompactDatabase to refuse existing backup destination")
	}

	// Valid CompactDatabase succeeds with file-backed VACUUM, preserves
	// database_id, and does not prune unrelated expired receipts.
	goodBackup := filepath.Join(backupDir, "compact.db")
	receipt, err := CompactDatabase(budget(t), validCfg, goodBackup)
	if err != nil {
		t.Fatalf("CompactDatabase: %v", err)
	}
	if receipt.DatabaseID != dbID || receipt.FreelistAfter != 0 || receipt.Checkpoint.Busy != 0 {
		t.Fatalf("unexpected CompactReceipt: %+v", receipt)
	}
	ro2, err := OpenOfflineVerified(budget(t), validCfg, true)
	if err != nil {
		t.Fatal(err)
	}
	defer ro2.Close()
	if err := ro2.Read(budget(t), func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, "SELECT count(*) FROM receipts WHERE request_id='exp-1'").Scan(&expCount)
	}); err != nil || expCount != 1 {
		t.Fatalf("expected expired receipt preserved across CompactDatabase: count=%d err=%v", expCount, err)
	}
}
