package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
	"modernc.org/sqlite"
)

const (
	defaultOnlineBackupPagesPerStep int32         = 512
	defaultOnlineBackupStepSleep    time.Duration = time.Millisecond
	onlineBackupMethodName                        = "sqlite_online_backup_held_wal_read_tx"
)

// OnlineBackupOptions configures bounded, cancellable online SQLite snapshots.
type OnlineBackupOptions struct {
	// PagesPerStep bounds pages copied per sqlite3_backup_step call (default 512).
	PagesPerStep int32
	// StepSleep yields between bounded steps (default 1ms; negative disables sleep).
	StepSleep time.Duration
	// OnStep optionally observes progress after each completed step; returning an error aborts cleanly.
	OnStep func(steps int) error
}

// OnlineBackupReceipt extends BackupReceipt with step/method evidence for online snapshots.
type OnlineBackupReceipt struct {
	BackupReceipt
	Steps  int    `json:"steps"`
	Method string `json:"method"`
}

type sqliteBackupConn interface {
	NewBackup(dstUri string) (*sqlite.Backup, error)
}

// OnlineBackup produces a verified, consistent SQLite snapshot without blocking
// the serialized writer channel. It holds a read-only WAL snapshot transaction
// on a dedicated reader connection and copies pages in bounded, cancellable
// steps via SQLite's online backup API.
func (s *Store) OnlineBackup(ctx context.Context, destination string, opts OnlineBackupOptions) (receipt OnlineBackupReceipt, err error) {
	defer func() { err = classify(err) }()
	if !filepath.IsAbs(destination) || filepath.Clean(destination) != destination || filepath.Ext(destination) != ".db" || strings.ContainsAny(destination, "\x00?#") {
		return receipt, fail("invalid_argument", "canonical backup .db grant required")
	}
	if opts.PagesPerStep < 0 {
		return receipt, fail("invalid_argument", "pages per step must be non-negative")
	}
	pagesPerStep := opts.PagesPerStep
	if pagesPerStep == 0 {
		pagesPerStep = defaultOnlineBackupPagesPerStep
	}
	stepSleep := opts.StepSleep
	if stepSleep == 0 {
		stepSleep = defaultOnlineBackupStepSleep
	} else if stepSleep < 0 {
		stepSleep = 0
	}

	ctx, release, err := s.admit(ctx, false)
	if err != nil {
		return receipt, err
	}
	defer release()

	return s.onlineBackupOwned(ctx, destination, pagesPerStep, stepSleep, opts.OnStep)
}

func (s *Store) onlineBackupSourceDSN() string {
	path := s.config.Path
	if s.owner != nil {
		path = s.owner.path()
	}
	query := "mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)&_pragma=cache_size(-2048)&_pragma=temp_store(2)"
	if s.readOnly {
		query = "mode=ro&immutable=1&_pragma=query_only(1)&_pragma=busy_timeout(5000)&_pragma=cache_size(-2048)&_pragma=temp_store(2)"
	}
	return (&url.URL{Scheme: "file", Path: path, RawQuery: query}).String()
}

func (s *Store) onlineBackupOwned(ctx context.Context, destination string, pagesPerStep int32, stepSleep time.Duration, onStep func(int) error) (receipt OnlineBackupReceipt, err error) {
	parent, e := openPrivateDirectory(filepath.Dir(destination))
	if e != nil {
		return receipt, e
	}
	defer unix.Close(parent)
	if e = unix.Flock(parent, unix.LOCK_EX|unix.LOCK_NB); e != nil {
		return receipt, fail("conflict", "backup directory is already owned")
	}
	defer unix.Flock(parent, unix.LOCK_UN)

	dup, e := unix.Dup(parent)
	if e != nil {
		return receipt, e
	}
	dir := os.NewFile(uintptr(dup), fmt.Sprintf("/proc/self/fd/%d", parent))
	defer dir.Close()
	entries, e := dir.ReadDir(129)
	if e != nil && e != io.EOF {
		return receipt, e
	}
	if len(entries) >= 128 {
		return receipt, fail("resource_exhausted", "backup directory count limit reached")
	}
	var total int64
	for _, entry := range entries {
		info, e := entry.Info()
		if e != nil {
			return receipt, e
		}
		if !info.Mode().IsRegular() {
			return receipt, fail("permission_denied", "backup directory must contain regular outputs only")
		}
		total += info.Size()
	}
	if total >= 2*s.config.MaxDBBytes {
		return receipt, fail("resource_exhausted", "backup directory byte limit reached")
	}
	if err = s.diskCheck(); err != nil {
		return receipt, err
	}

	// Open a dedicated read-only connection so we never contend with s.writer
	// and never risk leaving a held transaction in s.rdb's pool on cancellation.
	srcDB, e := sql.Open("sqlite", s.onlineBackupSourceDSN())
	if e != nil {
		return receipt, e
	}
	srcDB.SetMaxOpenConns(1)
	defer srcDB.Close()

	srcConn, e := srcDB.Conn(ctx)
	if e != nil {
		return receipt, e
	}
	defer srcConn.Close()

	var pageCount, pageSize int64
	if e = srcConn.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pageCount); e != nil {
		return receipt, e
	}
	if e = srcConn.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); e != nil {
		return receipt, e
	}
	var destinationFS unix.Statfs_t
	if e = unix.Fstatfs(parent, &destinationFS); e != nil {
		return receipt, e
	}
	if destinationFS.Bavail*uint64(destinationFS.Bsize) < uint64(pageCount*pageSize+s.config.MinFreeBytes) {
		return receipt, fail("resource_exhausted", "backup destination free-space budget exhausted")
	}

	temp, e := os.CreateTemp(fmt.Sprintf("/proc/self/fd/%d", parent), ".storage-online-backup-*.db")
	if e != nil {
		return receipt, e
	}
	name := filepath.Base(temp.Name())
	temp.Close()
	unix.Unlinkat(parent, name, 0)
	defer unix.Unlinkat(parent, name, 0)
	tempPath := fmt.Sprintf("/proc/self/fd/%d/%s", parent, name)

	// Hold a read-only WAL snapshot transaction for the duration of stepped copying
	// so concurrent writers never cause sqlite3_backup_step to restart from page 1.
	if _, e = srcConn.ExecContext(ctx, "BEGIN DEFERRED"); e != nil {
		return receipt, e
	}
	var dummy int
	if e = srcConn.QueryRowContext(ctx, "SELECT 1 FROM sqlite_master LIMIT 1").Scan(&dummy); e != nil && !errors.Is(e, sql.ErrNoRows) {
		_, _ = srcConn.ExecContext(context.Background(), "ROLLBACK")
		return receipt, e
	}

	steps := 0
	copyErr := srcConn.Raw(func(driverConn any) error {
		bc, ok := driverConn.(sqliteBackupConn)
		if !ok {
			return fail("internal", "sqlite driver connection does not support online backup")
		}
		bk, err := bc.NewBackup(tempPath)
		if err != nil {
			return err
		}
		finished := false
		defer func() {
			if !finished {
				_ = bk.Finish()
			}
		}()

		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			more, err := bk.Step(pagesPerStep)
			if err != nil {
				return err
			}
			steps++
			if onStep != nil {
				if err := onStep(steps); err != nil {
					return err
				}
			}
			if !more {
				break
			}
			if stepSleep > 0 {
				timer := time.NewTimer(stepSleep)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
		}
		finished = true
		return bk.Finish()
	})
	_, _ = srcConn.ExecContext(context.Background(), "ROLLBACK")
	if copyErr != nil {
		return receipt, copyErr
	}

	fd, e := unix.Openat(parent, name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if e != nil {
		return receipt, e
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if e = unix.Fstat(fd, &st); e != nil {
		return receipt, e
	}
	if st.Size > s.config.MaxDBBytes || total+st.Size > 2*s.config.MaxDBBytes {
		return receipt, fail("resource_exhausted", "backup byte budget exceeded")
	}
	if e = unix.Fchmod(fd, 0600); e != nil {
		return receipt, e
	}
	if e = unix.Fsync(fd); e != nil {
		return receipt, e
	}

	candidate, e := sql.Open("sqlite", tempPath+"?mode=ro&immutable=1")
	if e != nil {
		return receipt, e
	}
	defer candidate.Close()
	var result, id string
	if e = candidate.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&result); e != nil || result != "ok" {
		return receipt, fail("corrupt", "backup integrity check failed")
	}
	if e = candidate.QueryRowContext(ctx, "SELECT database_id FROM storage_meta WHERE id=1").Scan(&id); e != nil || id != s.dbid {
		return receipt, fail("failed_precondition", "backup identity mismatch")
	}

	if e = unix.Linkat(parent, name, parent, filepath.Base(destination), 0); e != nil {
		return receipt, e
	}
	if e = unix.Unlinkat(parent, name, 0); e != nil {
		return receipt, e
	}
	if e = unix.Fsync(parent); e != nil {
		return receipt, e
	}
	return OnlineBackupReceipt{
		BackupReceipt: BackupReceipt{
			DatabaseID: s.dbid,
			Bytes:      st.Size,
			CreatedAt:  time.Now().UTC().Format(time.RFC3339Nano),
		},
		Steps:  steps,
		Method: onlineBackupMethodName,
	}, nil
}
