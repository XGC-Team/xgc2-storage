package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"github.com/XGC-Team/xgc2-storage/api"
)

// CoreDataUpgradeReceipt records an explicit offline conversion and its
// independently verified, non-overwriting pre-change backup.
type CoreDataUpgradeReceipt struct {
	DatabaseID string           `json:"database_id"`
	From       int              `json:"from"`
	To         int              `json:"to"`
	Committed  bool             `json:"committed"`
	Backup     BackupReceipt    `json:"backup"`
	Checkpoint CheckpointResult `json:"checkpoint"`
}

// CoreData13UpgradeReceipt preserves compatibility with 13->14 upgrade callers.
type CoreData13UpgradeReceipt = CoreDataUpgradeReceipt

// ensureWALMode switches a restored rollback-journal backup into WAL mode after
// pre-change verification and backup have already succeeded.
func (s *Store) ensureWALMode(ctx context.Context) error {
	var journal string
	if err := s.writer.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&journal); err != nil {
		return err
	}
	if strings.ToLower(journal) != "wal" {
		return fail("failed_precondition", "WAL unavailable")
	}
	return nil
}

// UpgradeCoreData13To14 is the single authorized offline Core-data 13->14 cut.
// The compiled Core-data module supplies the one typed-column operation. The
// Storage engine owns the exclusive database lock, backup and transaction;
// this entry is never called by Open or ordinary application startup.
func UpgradeCoreData13To14(ctx context.Context, config Config, destination string, addRunRecovery func(context.Context, *sql.Tx) error) (receipt CoreData13UpgradeReceipt, resultErr error) {
	if config.Create || addRunRecovery == nil {
		return receipt, fail("invalid_argument", "an existing database and the Core-data 13-to-14 operation are required")
	}
	if !filepath.IsAbs(destination) || filepath.Clean(destination) != destination || filepath.Ext(destination) != ".db" || strings.ContainsAny(destination, "\x00?#") {
		return receipt, fail("invalid_argument", "canonical backup .db grant required")
	}
	store, err := open(ctx, config, openUpgradeCore13)
	if err != nil {
		return receipt, err
	}
	defer func() { resultErr = errors.Join(resultErr, store.Close()) }()

	if err := store.Integrity(ctx); err != nil {
		return receipt, err
	}
	backup, err := store.Backup(ctx, destination)
	if err != nil {
		return receipt, err
	}
	receipt = CoreData13UpgradeReceipt{DatabaseID: store.dbid, From: 13, To: 14, Backup: backup}
	if err := store.ensureWALMode(ctx); err != nil {
		return receipt, err
	}
	err = store.Write(ctx, Durable, func(ctx context.Context, tx *sql.Tx) error {
		var version int
		if err := tx.QueryRowContext(ctx, "SELECT version FROM schema_versions WHERE module='coredata'").Scan(&version); err != nil {
			return err
		}
		if version != 13 {
			return fail("failed_precondition", "Core-data schema changed during the offline cut")
		}
		if err := addRunRecovery(ctx, tx); err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, "UPDATE schema_versions SET version=14 WHERE module='coredata' AND version=13")
		if err != nil {
			return err
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if changed != 1 {
			return fail("failed_precondition", "Core-data schema marker changed during the offline cut")
		}
		return nil
	})
	if err != nil {
		return receipt, err
	}
	receipt.Committed = true
	// Verify post-commit version 14 admission without mutating historical
	// collection declarations so 13->14 preserves the exact source manifest.
	if err := store.admitCoreDataForUpgrade(ctx, 14, 14, false); err != nil {
		return receipt, fmt.Errorf("committed coredata v14; post-commit verification failed: %w", err)
	}
	if err := store.Integrity(ctx); err != nil {
		return receipt, fmt.Errorf("committed coredata v14; post-commit verification failed: %w", err)
	}
	receipt.Checkpoint, err = store.checkpointTruncate(ctx)
	if err != nil {
		return receipt, fmt.Errorf("committed coredata v14; post-commit verification failed: %w", err)
	}
	if receipt.Checkpoint.Busy != 0 || receipt.Checkpoint.LogPages != receipt.Checkpoint.CheckpointedPages {
		return receipt, fmt.Errorf("committed coredata v14; post-commit verification failed: %w", fail("conflict", "upgraded database checkpoint did not join"))
	}
	return receipt, nil
}

// admitCoreDataForUpgrade verifies schema versions and collection index
// signatures without mutating lookups before backup. Every stored
// (namespace, collection) signature must match either the current manifest
// declaration or an explicitly allowlisted entry in Config.LegacyCollectionIndexes.
func (s *Store) admitCoreDataForUpgrade(ctx context.Context, from, to int, exactCompiledTarget bool) error {
	versions, err := s.storedVersions(ctx)
	if err != nil {
		return err
	}
	if versions["engine"] != engineVersion {
		return fail("failed_precondition", "offline Core-data cut requires the current engine schema")
	}
	used := s.usedModules()
	core, ok := s.modules["coredata"]
	targetOK := ok && used["coredata"] && versions["coredata"] == from
	if exactCompiledTarget {
		targetOK = targetOK && core.Version == to
	} else {
		targetOK = targetOK && core.Version >= to
	}
	if !targetOK {
		if exactCompiledTarget {
			return fail("failed_precondition", fmt.Sprintf("offline cut requires compiled Core-data == %d and stored Core-data %d", to, from))
		}
		return fail("failed_precondition", fmt.Sprintf("offline cut requires compiled Core-data >= %d and stored Core-data %d", to, from))
	}
	for _, id := range sortedModuleIDs(s.modules, used) {
		if id != "coredata" && versions[id] != s.modules[id].Version {
			return fail("failed_precondition", "offline cut refuses a noncurrent unrelated module")
		}
	}
	declared := make(map[[2]string]string)
	for _, namespace := range s.config.Manifest.Namespaces {
		for _, collection := range namespace.Collections {
			declared[[2]string{namespace.ID, collection.ID}] = indexSignature(collection)
		}
	}
	allowedLegacy := make(map[[2]string]string, len(s.config.LegacyCollectionIndexes))
	for _, legacy := range s.config.LegacyCollectionIndexes {
		key := [2]string{legacy.Namespace, legacy.Collection}
		if _, ok := declared[key]; !ok {
			return fail("invalid_argument", "legacy collection index declaration does not name a declared collection")
		}
		if _, dup := allowedLegacy[key]; dup {
			return fail("invalid_argument", "duplicate legacy collection index declaration")
		}
		if err := validateCollectionIndexes(legacy.Indexes); err != nil {
			return err
		}
		allowedLegacy[key] = indexSignature(api.Collection{Indexes: legacy.Indexes})
	}
	rows, err := s.writer.QueryContext(ctx, "SELECT namespace,collection,signature FROM collection_indexes")
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := 0
	var needsRebuild [][2]string
	legacyMatched := map[[2]string]string{}
	for rows.Next() {
		var namespace, collection, signature string
		if err := rows.Scan(&namespace, &collection, &signature); err != nil {
			return err
		}
		k := [2]string{namespace, collection}
		expected, ok := declared[k]
		if !ok {
			return fail("failed_precondition", "offline cut requires the existing collection declarations")
		}
		if signature != expected {
			legacySig, allowed := allowedLegacy[k]
			if !allowed || signature != legacySig {
				return fail("failed_precondition", "offline cut requires exact current or explicitly allowlisted historical collection index signatures")
			}
			needsRebuild = append(needsRebuild, k)
			legacyMatched[k] = signature
		}
		seen++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if seen != len(declared) {
		return fail("failed_precondition", "offline cut requires the existing collection declarations")
	}
	sort.Slice(needsRebuild, func(i, j int) bool {
		return needsRebuild[i][0]+"\x00"+needsRebuild[i][1] < needsRebuild[j][0]+"\x00"+needsRebuild[j][1]
	})
	s.pendingLegacyRebuilds = needsRebuild
	s.pendingLegacySignatures = legacyMatched
	return nil
}

func validateCollectionIndexes(indexes []api.Index) error {
	if len(indexes) > 16 {
		return fail("invalid_argument", "legacy collection exceeds index limit")
	}
	seen := map[string]bool{}
	for _, idx := range indexes {
		if !identifier(idx.ID) || seen[idx.ID] || len(idx.Fields) == 0 || len(idx.Fields) > 8 {
			return fail("invalid_argument", "invalid legacy index declaration")
		}
		seen[idx.ID] = true
		for _, f := range idx.Fields {
			if !identifier(f) {
				return fail("invalid_argument", "invalid legacy index field")
			}
		}
	}
	return nil
}
