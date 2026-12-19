package host

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/XGC-Team/xgc2-storage/api"
	"github.com/XGC-Team/xgc2-storage/engine"
)

func TestHostOnlineBackupConsistentNoOverwriteAndClosedRejection(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "db")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(root, "core.db")
	manifest := api.Manifest{
		Format: "storage-v1",
		Namespaces: []api.Namespace{{
			ID: "docs", Owner: "tests", Schema: "docs.v1",
			MaxScopes: 2, MaxReceipts: 16, ReceiptTTLSeconds: 3600,
			Collections: []api.Collection{{
				ID: "documents", MaxRecordBytes: 1 << 20, MaxRecords: 100, MaxBytes: 4 << 20,
				Retention: "tests", Recovery: "backup",
			}},
		}},
	}
	h, err := Open(ctx, Config{Path: dbPath, Create: true, Manifest: manifest})
	if err != nil {
		t.Fatal(err)
	}
	scope := api.Scope{Namespace: "docs", User: "u", Workspace: "w"}
	cl, err := h.Client(scope)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := cl.Snapshot(ctx, "read-ob", api.SnapshotRequest{Scope: scope, Queries: []api.Query{{Collection: "documents", Keys: []string{"k1"}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Batch(ctx, api.BatchRequest{
		Scope: scope, Expected: snap.Token, RequestID: "host-ob-1",
		Mutations: []api.Mutation{{Collection: "documents", Key: "k1", ExpectedVersion: "0", Data: json.RawMessage(`{"ok":true}`)}},
	}); err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(t.TempDir(), "out")
	if err := os.Mkdir(outDir, 0700); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(outDir, "host-online.db")
	receipt, err := h.OnlineBackup(ctx, dst, engine.OnlineBackupOptions{PagesPerStep: 64, StepSleep: -1})
	if err != nil {
		t.Fatalf("Host.OnlineBackup failed: %v", err)
	}
	if receipt.DatabaseID != h.DatabaseID() {
		t.Fatalf("database_id = %q, want %q", receipt.DatabaseID, h.DatabaseID())
	}
	if receipt.Steps < 1 || receipt.Bytes <= 0 {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	if _, err := h.OnlineBackup(ctx, dst, engine.OnlineBackupOptions{}); err == nil {
		t.Fatal("Host.OnlineBackup overwrote existing destination")
	}

	raw, err := sql.Open("sqlite", dst+"?mode=ro&immutable=1")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	var ic string
	if err := raw.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&ic); err != nil || ic != "ok" {
		t.Fatalf("integrity_check = %q, err = %v", ic, err)
	}

	if err := h.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := h.OnlineBackup(ctx, filepath.Join(outDir, "after-close.db"), engine.OnlineBackupOptions{}); err == nil {
		t.Fatal("closed Host accepted OnlineBackup")
	}
}
