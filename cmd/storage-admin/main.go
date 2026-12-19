package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/XGC-Team/xgc2-storage/engine"
	"github.com/XGC-Team/xgc2-storage/modules/coredata"
	"github.com/XGC-Team/xgc2-storage/registry"
)

func main() {
	if e := run(); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func run() error {
	if len(os.Args) < 2 {
		return errors.New("storage-admin: check | stats | checkpoint | backup | online-backup | compact | upgrade-coredata-13-to-14 | upgrade-coredata-14-to-15")
	}
	operation := os.Args[1]
	switch operation {
	case "check", "stats", "checkpoint", "backup", "online-backup", "compact", "upgrade-coredata-13-to-14", "upgrade-coredata-14-to-15":
	default:
		return errors.New("storage-admin: unknown operation")
	}
	flags := flag.NewFlagSet(operation, flag.ContinueOnError)
	var path, manifest, destination string
	var maxDBBytes int64
	var pagesPerStep int
	var stepSleep time.Duration
	flags.StringVar(&path, "db", "", "explicit offline database grant")
	flags.Int64Var(&maxDBBytes, "max-db-bytes", 1<<30, "finite owner database capacity in bytes")
	flags.StringVar(&manifest, "manifest", "", "deployment manifest of the database")
	flags.StringVar(&destination, "destination", "", "absent backup destination in private managed directory")
	flags.IntVar(&pagesPerStep, "pages-per-step", 512, "bounded SQLite pages per online-backup step")
	flags.DurationVar(&stepSleep, "step-sleep", time.Millisecond, "yield sleep between online-backup steps (negative disables)")
	if e := flags.Parse(os.Args[2:]); e != nil {
		return e
	}
	if path == "" || manifest == "" {
		return errors.New("storage-admin: db and manifest required")
	}
	if flags.NArg() != 0 {
		return errors.New("storage-admin: unexpected positional arguments")
	}
	needsBackup := operation == "backup" || operation == "online-backup" || operation == "compact" || operation == "upgrade-coredata-13-to-14" || operation == "upgrade-coredata-14-to-15"
	if needsBackup && (!filepath.IsAbs(destination) || filepath.Clean(destination) != destination || filepath.Ext(destination) != ".db" || strings.ContainsAny(destination, "\x00?#")) {
		return errors.New("storage-admin: canonical absolute backup .db destination required")
	}
	f, e := os.Open(manifest)
	if e != nil {
		return e
	}
	m, e := engine.DecodeManifest(f)
	f.Close()
	if e != nil {
		return e
	}
	timeout := 30 * time.Second
	if operation == "compact" || operation == "upgrade-coredata-13-to-14" || operation == "upgrade-coredata-14-to-15" {
		timeout = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	switch operation {
	case "upgrade-coredata-13-to-14":
		result, err := coredata.Upgrade13To14(ctx, engine.Config{Path: path, Manifest: m, Modules: registry.Compiled(), MaxDBBytes: maxDBBytes, CallBudget: timeout}, destination)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	case "upgrade-coredata-14-to-15":
		result, err := coredata.Upgrade14To15(ctx, engine.Config{Path: path, Manifest: m, Modules: registry.Compiled(), MaxDBBytes: maxDBBytes, CallBudget: timeout}, destination)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	case "compact":
		result, err := engine.CompactDatabase(ctx, engine.Config{Path: path, Manifest: m, Modules: registry.Compiled(), MaxDBBytes: maxDBBytes, CallBudget: timeout}, destination)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	// Administration admits the current stored schema without conversion.
	store, e := engine.Open(ctx, engine.Config{Path: path, Manifest: m, Modules: registry.Compiled(), MaxDBBytes: maxDBBytes})
	if e != nil {
		return e
	}
	defer store.Close()
	var result any
	switch operation {
	case "check":
		if e = store.Integrity(ctx); e != nil {
			return e
		}
		result = map[string]string{"integrity": "ok"}
	case "stats":
		result, e = store.Stats()
	case "checkpoint":
		result, e = store.Checkpoint(ctx)
	case "backup":
		result, e = store.Backup(ctx, destination)
	case "online-backup":
		result, e = store.OnlineBackup(ctx, destination, engine.OnlineBackupOptions{
			PagesPerStep: int32(pagesPerStep),
			StepSleep:    stepSleep,
		})
	}
	if e != nil {
		return e
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
