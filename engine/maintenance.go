package engine

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	workCheckpoint uint32 = 1 << iota
	workExpire
)

// maintenanceRetry is how long failed maintenance waits before it tries again,
// so that a transient failure does not switch the work off until the next event.
var maintenanceRetry = 30 * time.Second

// maintenance runs the owner's background work. It is event driven: a commit
// arms a checkpoint, a stored receipt arms its own expiry, and an idle
// database wakes nothing. A checkpoint also makes relaxed commits durable.
type maintenance struct {
	store *Store
	kick  chan struct{}
	work  atomic.Uint32
	stop  context.CancelFunc
	done  chan struct{}
	once  sync.Once

	mu                sync.Mutex
	checkpointTimer   *time.Timer
	checkpointDue     time.Time
	checkpointRunning bool
	checkpointBackoff time.Duration
	stopping          bool
	expiryTimer       *time.Timer
	expiryAt          int64 // Unix second the expiry timer is armed for; 0 when none
	faultCheckpoint   bool
	faultExpiry       int64
}

var errNoExpiredReceipts = errors.New("no expired receipts")

func (s *Store) startMaintenance(needsCheckpoint bool) {
	runCtx, stop := context.WithCancel(context.Background())
	m := &maintenance{store: s, kick: make(chan struct{}, 1), stop: stop, done: make(chan struct{})}
	s.maintenance = m
	if at, ok, err := s.nextExpiry(runCtx); err != nil {
		if m.report(runCtx, err) {
			m.armExpiry(time.Now().Add(maintenanceRetry).Unix())
		}
	} else if ok {
		m.armExpiry(at)
	}
	if needsCheckpoint {
		m.request(workCheckpoint)
	}
	go m.run(runCtx)
}

func (s *Store) stopMaintenance() {
	m := s.maintenance
	if m == nil {
		return
	}
	m.once.Do(func() {
		m.stop()
		m.mu.Lock()
		m.stopping = true
		for _, t := range []*time.Timer{m.checkpointTimer, m.expiryTimer} {
			if t != nil {
				t.Stop()
			}
		}
		m.checkpointTimer = nil
		m.checkpointDue = time.Time{}
		m.work.Store(0)
		m.mu.Unlock()
		<-m.done
	})
}

func (m *maintenance) run(ctx context.Context) {
	defer close(m.done)
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.kick:
		}
		m.mu.Lock()
		work := m.work.Swap(0)
		if work&workCheckpoint != 0 {
			m.checkpointRunning = true
		}
		m.mu.Unlock()
		if work&workCheckpoint != 0 {
			res, err := m.checkpoint(ctx)
			retry := m.report(ctx, err)
			pendingReclaim := err == nil && (res.Busy != 0 || res.LogPages > res.CheckpointedPages || m.store.walSize() >= m.store.config.MaxWALBytes)
			m.mu.Lock()
			if retry {
				m.checkpointBackoff = 0
				m.scheduleCheckpointLocked(maintenanceRetry)
			} else if pendingReclaim {
				m.scheduleCheckpointLocked(m.nextCheckpointBackoffLocked())
			} else {
				m.checkpointBackoff = 0
			}
			m.checkpointRunning = false
			m.mu.Unlock()
		}
		if work&workExpire != 0 && m.report(ctx, m.expire(ctx)) {
			m.armExpiry(time.Now().Add(maintenanceRetry).Unix())
		}
	}
}

func (m *maintenance) request(work uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requestLocked(work)
}

func (m *maintenance) requestLocked(work uint32) {
	if m.stopping {
		return
	}
	m.work.Or(work)
	select {
	case m.kick <- struct{}{}:
	default:
	}
}

// report counts and delivers a failure and tells whether the work should be
// retried. A failure while the owner shuts down is expected and ignored.
func (m *maintenance) report(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	m.store.maintenanceErrs.Add(1)
	if m.store.config.OnMaintenanceError != nil {
		m.store.config.OnMaintenanceError(err)
	}
	return true
}

// afterCommit decides whether the WAL needs attention. A WAL over the
// threshold is checkpointed at once; otherwise one checkpoint is scheduled a
// fixed delay after the first commit that follows the previous one.
func (m *maintenance) afterCommitLocked() {
	if m.store.walSize() >= m.store.config.CheckpointBytes {
		if m.checkpointTimer != nil {
			m.checkpointTimer.Stop()
			m.checkpointTimer = nil
			m.checkpointDue = time.Time{}
		}
		m.requestLocked(workCheckpoint)
		return
	}
	m.scheduleCheckpointLocked(m.store.config.CheckpointDelay)
}

// scheduleCheckpointLocked retains the earliest armed checkpoint deadline so
// a shorter backoff or retry timer always replaces a longer delayed timer.
func (m *maintenance) scheduleCheckpointLocked(delay time.Duration) {
	if m.stopping {
		return
	}
	if delay < 0 {
		delay = 0
	}
	due := time.Now().Add(delay)
	if m.checkpointTimer != nil && !due.Before(m.checkpointDue) {
		return
	}
	if m.checkpointTimer != nil {
		m.checkpointTimer.Stop()
	}
	m.checkpointDue = due
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		m.mu.Lock()
		if m.checkpointTimer == timer {
			m.checkpointTimer = nil
			m.checkpointDue = time.Time{}
			m.requestLocked(workCheckpoint)
		}
		m.mu.Unlock()
	})
	m.checkpointTimer = timer
}

func (m *maintenance) nextCheckpointBackoffLocked() time.Duration {
	base := m.store.config.CheckpointDelay
	if base <= 0 || base > 100*time.Millisecond {
		base = 100 * time.Millisecond
	}
	if base > maintenanceRetry {
		base = maintenanceRetry
	}
	if m.checkpointBackoff <= 0 {
		m.checkpointBackoff = base
		return m.checkpointBackoff
	}
	next := m.checkpointBackoff * 2
	if next > maintenanceRetry {
		next = maintenanceRetry
	}
	m.checkpointBackoff = next
	return next
}

func (m *maintenance) checkpoint(ctx context.Context) (CheckpointResult, error) {
	return m.store.Checkpoint(ctx)
}

// armExpiry schedules the next receipt pruning at the given expiry time. A
// later time never replaces an earlier one that is already armed.
func (m *maintenance) armExpiry(at int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.armExpiryLocked(at)
}

func (m *maintenance) armExpiryLocked(at int64) {
	if m.stopping {
		return
	}
	if m.expiryAt != 0 && at >= m.expiryAt {
		return
	}
	if m.expiryTimer != nil {
		m.expiryTimer.Stop()
	}
	m.expiryAt = at
	// A receipt is expired once its time is strictly in the past.
	m.expiryTimer = time.AfterFunc(max(time.Until(time.Unix(at+1, 0)), 0), func() { m.request(workExpire) })
}

// A possible COMMIT needs one existing checkpoint/expiry opportunity, not a
// synthetic commit count. An unjoined writer retains the need while fenced;
// an explicit close/reopen re-establishes checkpoint and receipt expiry.
func (m *maintenance) possibleCommit(settled bool, expiry int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !settled {
		m.faultCheckpoint = true
		if expiry != 0 && (m.faultExpiry == 0 || expiry < m.faultExpiry) {
			m.faultExpiry = expiry
		}
		return
	}
	if m.stopping {
		return
	}
	m.afterCommitLocked()
	if expiry != 0 {
		m.armExpiryLocked(expiry)
	}
}

// A deadline can fence an attempt between physical settlement and recording
// its possible-COMMIT work. Once that exact attempt joins and the replacement
// is usable, promote only the already-retained fault opportunities.
func (m *maintenance) activatePendingAfterJoin() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopping {
		return
	}
	if m.faultCheckpoint {
		m.faultCheckpoint = false
		m.afterCommitLocked()
	}
	if m.faultExpiry != 0 {
		at := m.faultExpiry
		m.faultExpiry = 0
		m.armExpiryLocked(at)
	}
}

func (m *maintenance) expire(ctx context.Context) error {
	m.mu.Lock()
	m.expiryAt = 0
	m.mu.Unlock()
	for ctx.Err() == nil {
		n, err := m.store.PruneExpiredReceipts(ctx, time.Now(), 256)
		if err != nil {
			return err
		}
		if n < 256 {
			break
		}
	}
	at, ok, err := m.store.nextExpiry(ctx)
	if err != nil {
		return err
	}
	if ok {
		m.armExpiry(at)
	}
	return nil
}

// nextExpiry reports the earliest receipt expiry, distinguishing an empty table
// from a transient SQL error so maintenance retries instead of stalling expiry.
func (s *Store) nextExpiry(ctx context.Context) (int64, bool, error) {
	var at sql.NullInt64
	if err := s.rdb.QueryRowContext(ctx, "SELECT min(expires) FROM receipts").Scan(&at); err != nil {
		return 0, false, err
	}
	if !at.Valid {
		return 0, false, nil
	}
	return at.Int64, true, nil
}

// PruneExpiredReceipts deletes at most limit receipts that expired before the
// given time and releases their quota counters. It is relaxed: losing a prune
// to a power failure only repeats it. Zero expired rows roll back cleanly
// without issuing an empty commit.
func (s *Store) PruneExpiredReceipts(ctx context.Context, before time.Time, limit int) (deleted int64, err error) {
	defer func() { err = classify(err) }()
	if limit < 1 || limit > 1000 || before.After(time.Now()) {
		return 0, fail("invalid_argument", "bounded past-expiry maintenance required")
	}
	var applied int64 // the callback may outlive a canceled caller
	err = s.write(ctx, Relaxed, false, func(ctx context.Context, tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, "DELETE FROM receipts WHERE rowid IN (SELECT rowid FROM receipts WHERE expires<? ORDER BY expires LIMIT ?) RETURNING scope", before.Unix(), limit)
		if err != nil {
			return err
		}
		perScope := map[string]int64{}
		for rows.Next() {
			var scope string
			if err = rows.Scan(&scope); err != nil {
				rows.Close()
				return err
			}
			perScope[scope]++
			applied++
		}
		if err = errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if applied == 0 {
			return errNoExpiredReceipts
		}
		for scope, n := range perScope {
			if _, err = tx.ExecContext(ctx, "UPDATE scopes SET receipts=max(receipts-?,0) WHERE scope=?", n, scope); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, errNoExpiredReceipts) && DefinitelyNotCommitted(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	s.receiptsPruned.Add(uint64(applied))
	return applied, nil
}
