package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/XGC-Team/xgc2-storage/api"
	"github.com/XGC-Team/xgc2-storage/engine"
	"github.com/XGC-Team/xgc2-storage/registry"
)

func TestStorageAdminOnlineBackupCLI(t *testing.T) {
	root := t.TempDir()
	dbDir := filepath.Join(root, "db")
	if err := os.Mkdir(dbDir, 0700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(dbDir, "core.db")
	manifestPath := filepath.Join(root, "manifest.json")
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
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, rawManifest, 0600); err != nil {
		t.Fatal(err)
	}
	s, err := engine.Open(context.Background(), engine.Config{Path: dbPath, Create: true, Manifest: manifest, Modules: registry.Compiled()})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	bin := filepath.Join(root, "storage-admin")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build storage-admin: %v: %s", err, out)
	}
	outDir := filepath.Join(root, "backups")
	if err := os.Mkdir(outDir, 0700); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(outDir, "snap.db")
	cmd := exec.Command(bin, "online-backup", "--db", dbPath, "--manifest", manifestPath, "--destination", dst, "--pages-per-step", "64", "--step-sleep", "-1ms")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("storage-admin online-backup failed: %v stderr=%s", err, stderr.String())
	}
	var receipt engine.OnlineBackupReceipt
	if err := json.Unmarshal(stdout.Bytes(), &receipt); err != nil {
		t.Fatalf("decode receipt: %v raw=%s", err, stdout.String())
	}
	if receipt.DatabaseID == "" || receipt.Bytes <= 0 || receipt.Steps < 1 || receipt.Method != "sqlite_online_backup_held_wal_read_tx" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}

	// Second call to same destination must fail (no-overwrite)
	again := exec.Command(bin, "online-backup", "--db", dbPath, "--manifest", manifestPath, "--destination", dst)
	if err := again.Run(); err == nil {
		t.Fatal("storage-admin online-backup overwrote existing output")
	}
}
