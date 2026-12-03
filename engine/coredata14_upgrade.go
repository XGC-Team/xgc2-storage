package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/XGC-Team/xgc2-storage/api"
	"golang.org/x/sys/unix"
)

// CompactReceipt records an explicit offline VACUUM compaction and its
// independently verified, non-overwriting pre-compaction backup.
type CompactReceipt struct {
	DatabaseID     string           `json:"database_id"`
	BytesBefore    int64            `json:"bytes_before"`
	BytesAfter     int64            `json:"bytes_after"`
	FreelistBefore int64            `json:"freelist_before"`
	FreelistAfter  int64            `json:"freelist_after"`
	Backup         BackupReceipt    `json:"backup"`
	Checkpoint     CheckpointResult `json:"checkpoint"`
}

func verifyForeignKeys(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}) error {
	rows, err := q.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		var table, parent string
		var rowid, fkid sql.NullInt64
		_ = rows.Scan(&table, &rowid, &parent, &fkid)
		return fail("data_loss", fmt.Sprintf("foreign key violation on table %s referencing %s", table, parent))
	}
	return rows.Err()
}

func (s *Store) pageUsage(ctx context.Context) (totalBytes, freelist int64, err error) {
	var pageCount, pageSize int64
	if err = s.writer.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pageCount); err != nil {
		return 0, 0, err
	}
	if err = s.writer.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil {
		return 0, 0, err
	}
	if err = s.writer.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&freelist); err != nil {
		return 0, 0, err
	}
	return pageCount * pageSize, freelist, nil
}

func (s *Store) checkOwnerFreeSpace(requiredBytes int64) error {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(s.owner.parent, &fs); err != nil {
		return err
	}
	avail := fs.Bavail * uint64(fs.Bsize)
	if requiredBytes < 0 {
		requiredBytes = 0
	}
	if avail < uint64(requiredBytes) {
		return fail("resource_exhausted", "database directory free-space budget exhausted for offline operation")
	}
	return nil
}

func sqliteTempDir() string {
	candidates := []string{
		os.Getenv("SQLITE_TMPDIR"),
		os.Getenv("TMPDIR"),
		"/var/tmp",
		"/usr/tmp",
		"/tmp",
		".",
	}
	for _, dir := range candidates {
		if dir == "" {
			continue
		}
		info, err := os.Stat(dir)
		if err == nil && info.IsDir() && unix.Access(dir, unix.W_OK|unix.X_OK) == nil {
			return dir
		}
	}
	return "."
}

func (s *Store) checkCompactFreeSpace(bytesBefore int64) error {
	if bytesBefore < 0 {
		bytesBefore = 0
	}
	var ownerFS, tempFS unix.Statfs_t
	if err := unix.Fstatfs(s.owner.parent, &ownerFS); err != nil {
		return err
	}
	tempDir := sqliteTempDir()
	if err := unix.Statfs(tempDir, &tempFS); err != nil {
		return err
	}
	if ownerFS.Fsid == tempFS.Fsid {
		need := uint64(2*bytesBefore + s.config.MinFreeBytes)
		if ownerFS.Bavail*uint64(ownerFS.Bsize) < need {
			return fail("resource_exhausted", "database/temp filesystem free-space budget exhausted for offline compaction")
		}
		return nil
	}
	need := uint64(bytesBefore + s.config.MinFreeBytes)
	if ownerFS.Bavail*uint64(ownerFS.Bsize) < need {
		return fail("resource_exhausted", "database directory free-space budget exhausted for offline compaction")
	}
	if tempFS.Bavail*uint64(tempFS.Bsize) < need {
		return fail("resource_exhausted", "temporary directory free-space budget exhausted for offline compaction")
	}
	return nil
}

// checkpointTruncate issues an explicit PRAGMA wal_checkpoint(TRUNCATE) under
// writer admission so offline migration/compaction barriers always verify a
// full truncation rather than a passive pass.
func (s *Store) checkpointTruncate(ctx context.Context) (out CheckpointResult, err error) {
	defer func() { err = classify(err) }()
	ctx, release, err := s.admit(ctx, true)
	if err != nil {
		return out, err
	}
	defer func() { releaseWriterAfter(err, release) }()
	var result CheckpointResult
	err = s.waitPhysical(ctx, func() error {
		e := s.writer.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&result.Busy, &result.LogPages, &result.CheckpointedPages)
		if e == nil {
			s.checkpoints.Add(1)
			if result.CheckpointedPages > 0 {
				s.durabilityEstimates.Add(2)
			}
		}
		if writerConnectionLost(e) {
			settled, settleErr := s.settleFailedWriter(ctx)
			return newWriteError(errors.Join(e, settleErr), WriteNotCommitted, settled)
		}
		if e != nil {
			return newWriteError(e, WriteNotCommitted, true)
		}
		return nil
	}, nil, WriteNotCommitted, false)
	if err == nil {
		out = result
	}
	return out, err
}

// UpgradeCoreData14To15 is the single authorized offline Core-data 14->15 cut.
// It acquires the exclusive owner lock, verifies schema & allowlisted index
// declarations before backup, writes a verified non-overwriting .db backup,
// checks free space for shadow tables + WAL, runs the compiled Core-data 14->15
// migration plus any explicitly allowlisted collection index rebuilds inside a
// single Durable transaction with PRAGMA foreign_keys = ON and
// PRAGMA foreign_key_check verification, then runs read-only post-commit
// schema verification, integrity, and a joined TRUNCATE checkpoint.
func UpgradeCoreData14To15(ctx context.Context, config Config, destination string, migrate func(context.Context, *sql.Tx) error) (receipt CoreDataUpgradeReceipt, resultErr error) {
	if config.Create || migrate == nil {
		return receipt, fail("invalid_argument", "an existing database and the Core-data 14-to-15 operation are required")
	}
	if !filepath.IsAbs(destination) || filepath.Clean(destination) != destination || filepath.Ext(destination) != ".db" || strings.ContainsAny(destination, "\x00?#") {
		return receipt, fail("invalid_argument", "canonical backup .db grant required")
	}
	store, err := open(ctx, config, openUpgradeCore14)
	if err != nil {
		return receipt, err
	}
	defer func() { resultErr = errors.Join(resultErr, store.Close()) }()

	if err := store.Integrity(ctx); err != nil {
		return receipt, err
	}
	dbBytes, _, err := store.pageUsage(ctx)
	if err != nil {
		return receipt, err
	}
	backup, err := store.Backup(ctx, destination)
	if err != nil {
		return receipt, err
	}
	// Record the verified backup in the receipt immediately so any later
	// pre-commit or post-commit failure still surfaces its backup receipt.
	receipt = CoreDataUpgradeReceipt{DatabaseID: store.dbid, From: 14, To: 15, Backup: backup}
	if err := store.checkOwnerFreeSpace(dbBytes + dbBytes/2 + store.config.MinFreeBytes); err != nil {
		return receipt, err
	}
	if err := store.ensureWALMode(ctx); err != nil {
		return receipt, err
	}
	declared := make(map[[2]string]api.Collection)
	for _, n := range store.config.Manifest.Namespaces {
		for _, c := range n.Collections {
			declared[[2]string{n.ID, c.ID}] = c
		}
	}
	err = store.Write(ctx, Durable, func(ctx context.Context, tx *sql.Tx) error {
		var version int
		if err := tx.QueryRowContext(ctx, "SELECT version FROM schema_versions WHERE module='coredata'").Scan(&version); err != nil {
			return err
		}
		if version != 14 {
			return fail("failed_precondition", "Core-data schema changed during the offline cut")
		}
		if err := migrate(ctx, tx); err != nil {
			return err
		}
		for _, k := range store.pendingLegacyRebuilds {
			var currentSig string
			if err := tx.QueryRowContext(ctx, "SELECT signature FROM collection_indexes WHERE namespace=? AND collection=?", k[0], k[1]).Scan(&currentSig); err != nil {
				return err
			}
			if currentSig != store.pendingLegacySignatures[k] {
				return fail("failed_precondition", "collection index signature changed during offline cut")
			}
			c := declared[k]
			if err := rebuildLookups(ctx, tx, k[0], c); err != nil {
				return fmt.Errorf("rebuilding allowlisted indexes of %s/%s: %w", k[0], k[1], classify(err))
			}
			if _, err := tx.ExecContext(ctx, "UPDATE collection_indexes SET signature=? WHERE namespace=? AND collection=?", indexSignature(c), k[0], k[1]); err != nil {
				return err
			}
		}
		if err := verifyForeignKeys(ctx, tx); err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, "UPDATE schema_versions SET version=15 WHERE module='coredata' AND version=14")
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
	if err := store.verifyCurrentSchema(ctx); err != nil {
		return receipt, fmt.Errorf("committed coredata v15; post-commit verification failed: %w", err)
	}
	if err := store.Integrity(ctx); err != nil {
		return receipt, fmt.Errorf("committed coredata v15; post-commit verification failed: %w", err)
	}
	receipt.Checkpoint, err = store.checkpointTruncate(ctx)
	if err != nil {
		return receipt, fmt.Errorf("committed coredata v15; post-commit verification failed: %w", err)
	}
	if receipt.Checkpoint.Busy != 0 || receipt.Checkpoint.LogPages != receipt.Checkpoint.CheckpointedPages {
		return receipt, fmt.Errorf("committed coredata v15; post-commit verification failed: %w", fail("conflict", "upgraded database checkpoint did not join"))
	}
	return receipt, nil
}

// CompactDatabase runs an explicit offline VACUUM outside any migration or
// ordinary write transaction. It acquires the exclusive owner lock, verifies
// exact schema & index signatures without mutation, writes a verified
// non-overwriting .db backup, checks file-backed temp + owner filesystem space,
// closes internal reader handles so VACUUM never contends with snapshots,
// executes file-backed VACUUM, re-verifies database_id, PRAGMA integrity_check,
// and PRAGMA foreign_key_check, and finishes with a joined TRUNCATE checkpoint.
func CompactDatabase(ctx context.Context, config Config, backupDestination string) (receipt CompactReceipt, resultErr error) {
	if config.Create {
		return receipt, fail("invalid_argument", "an existing database is required for offline compaction")
	}
	if !filepath.IsAbs(backupDestination) || filepath.Clean(backupDestination) != backupDestination || filepath.Ext(backupDestination) != ".db" || strings.ContainsAny(backupDestination, "\x00?#") {
		return receipt, fail("invalid_argument", "canonical backup .db grant required")
	}
	store, err := open(ctx, config, openCompact)
	if err != nil {
		return receipt, err
	}
	defer func() { resultErr = errors.Join(resultErr, store.Close()) }()

	if err := store.Integrity(ctx); err != nil {
		return receipt, err
	}
	bytesBefore, freelistBefore, err := store.pageUsage(ctx)
	if err != nil {
		return receipt, err
	}
	backup, err := store.Backup(ctx, backupDestination)
	if err != nil {
		return receipt, err
	}
	receipt = CompactReceipt{
		DatabaseID:     store.dbid,
		BytesBefore:    bytesBefore,
		FreelistBefore: freelistBefore,
		Backup:         backup,
	}
	if err := store.checkCompactFreeSpace(bytesBefore); err != nil {
		return receipt, err
	}
	if err := store.ensureWALMode(ctx); err != nil {
		return receipt, err
	}
	var tempStore int
	if err := store.writer.QueryRowContext(ctx, "PRAGMA temp_store").Scan(&tempStore); err != nil {
		return receipt, err
	}
	if tempStore != 1 {
		return receipt, fail("failed_precondition", "offline compaction requires file-backed temp_store=FILE")
	}
	// Close the internal reader pool before VACUUM so zero concurrent read
	// transactions can hold a snapshot and prevent exclusive compaction.
	if store.rdb != nil {
		if err := store.rdb.Close(); err != nil {
			return receipt, err
		}
		store.rdb = nil
	}
	var preCP CheckpointResult
	if err := store.writer.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&preCP.Busy, &preCP.LogPages, &preCP.CheckpointedPages); err != nil {
		return receipt, err
	}
	if preCP.Busy != 0 || preCP.LogPages != preCP.CheckpointedPages {
		return receipt, fail("conflict", "pre-compaction checkpoint could not join all database users")
	}
	if _, err := store.writer.ExecContext(ctx, "VACUUM"); err != nil {
		return receipt, classify(err)
	}
	var postID string
	if err := store.writer.QueryRowContext(ctx, "SELECT database_id FROM storage_meta WHERE id=1").Scan(&postID); err != nil {
		return receipt, err
	}
	if postID != store.dbid {
		return receipt, fail("data_loss", "compacted database identity mismatch")
	}
	var integrity string
	if err := store.writer.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&integrity); err != nil {
		return receipt, err
	}
	if integrity != "ok" {
		return receipt, fail("corrupt", integrity)
	}
	if err := verifyForeignKeys(ctx, store.writer); err != nil {
		return receipt, err
	}
	var cp CheckpointResult
	if err := store.writer.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&cp.Busy, &cp.LogPages, &cp.CheckpointedPages); err != nil {
		return receipt, err
	}
	if cp.Busy != 0 || cp.LogPages != cp.CheckpointedPages {
		return receipt, fail("conflict", "compacted database checkpoint did not join")
	}
	bytesAfter, freelistAfter, err := store.pageUsage(ctx)
	if err != nil {
		return receipt, err
	}
	receipt.DatabaseID = postID
	receipt.BytesAfter = bytesAfter
	receipt.FreelistAfter = freelistAfter
	receipt.Checkpoint = cp
	return receipt, nil
}
