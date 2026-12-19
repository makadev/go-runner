package runner

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

const sqliteSchema = `PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS jobs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  payload_json TEXT NOT NULL DEFAULT '{}',
  idempotency_key TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 8,
  last_error TEXT NOT NULL DEFAULT '',
  run_at TEXT,        -- RFC3339Nano UTC (or NULL for immediate)
  locked_at TEXT,     -- RFC3339Nano UTC (or NULL for unlocked)
  locked_by TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
  updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
  finished_at TEXT    -- RFC3339Nano UTC (or NULL when not finished)
);

CREATE INDEX IF NOT EXISTS jobs_status_runat_id_idx ON jobs (status, run_at, id);
CREATE INDEX IF NOT EXISTS jobs_lockedat_idx ON jobs (locked_at);

CREATE UNIQUE INDEX IF NOT EXISTS jobs_idempotency_uidx
  ON jobs (idempotency_key)
  WHERE idempotency_key IS NOT NULL;
`

type sqliteStore struct {
	db *sql.DB
}

func newSQLiteStore(t *testing.T) (*sqliteStore, func()) {
	t.Helper()

	db, err := sql.Open("sqlite", "file:runner-test?mode=memory&cache=shared")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := db.Exec(sqliteSchema); err != nil {
		_ = db.Close()
		t.Fatalf("apply schema: %v", err)
	}
	return &sqliteStore{db: db}, func() { _ = db.Close() }
}

func (s *sqliteStore) CreateJob(ctx context.Context, typ string, payload json.RawMessage, opt EnqueueOptions) (Job, error) {
	maxAttempts := opt.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 8
	}
	var idem any
	if opt.IdempotencyKey != nil && *opt.IdempotencyKey != "" {
		idem = *opt.IdempotencyKey
	}
	var runAt any
	if opt.RunAt != nil && !opt.RunAt.IsZero() {
		runAt = opt.RunAt.UTC().Format(time.RFC3339Nano)
	}

	const q = `
INSERT INTO jobs (type, status, payload_json, idempotency_key, max_attempts, run_at)
VALUES (?, 'pending', ?, ?, ?, ?)
RETURNING id, type, status, payload_json, idempotency_key, attempts, max_attempts, last_error,
  run_at, locked_at, locked_by, created_at, updated_at, finished_at;
`
	row := s.db.QueryRowContext(ctx, q, typ, string(payload), idem, maxAttempts, runAt)
	return scanSQLiteJob(row)
}

func (s *sqliteStore) ListRunnableIDs(ctx context.Context, limit int64, reclaimRunningBefore time.Time) ([]int64, error) {
	reclaimBeforeStr := reclaimRunningBefore.UTC().Format(time.RFC3339Nano)
	// Same set of jobs that ClaimJob accepts: due pending jobs and running jobs whose
	// lock expired (their worker crashed or was killed).
	const q = `
SELECT id
FROM jobs
WHERE (
    status = 'pending'
    AND (run_at IS NULL OR run_at = '' OR run_at <= strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
  )
  OR (
    status = 'running'
    AND locked_at IS NOT NULL
    AND locked_at != ''
    AND locked_at <= ?
  )
ORDER BY id ASC
LIMIT ?;
`
	rows, err := s.db.QueryContext(ctx, q, reclaimBeforeStr, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (s *sqliteStore) ClaimJob(ctx context.Context, id int64, lockedBy string, reclaimRunningBefore time.Time) (Job, error) {
	reclaimBeforeStr := reclaimRunningBefore.UTC().Format(time.RFC3339Nano)
	const q = `
UPDATE jobs
SET
  status = 'running',
  -- A reclaimed job's previous attempt never finished: count it as a failed attempt.
  attempts = attempts + CASE WHEN status = 'running' THEN 1 ELSE 0 END,
  last_error = CASE WHEN status = 'running' THEN 'runner: lock expired, job reclaimed' ELSE last_error END,
  locked_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
  locked_by = ?,
  updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
WHERE id = ?
  AND (
    status = 'pending'
    OR (
      status = 'running'
      AND locked_at IS NOT NULL
      AND locked_at != ''
      AND locked_at <= ?
    )
  )
RETURNING id, type, status, payload_json, idempotency_key, attempts, max_attempts, last_error,
  run_at, locked_at, locked_by, created_at, updated_at, finished_at;
`
	row := s.db.QueryRowContext(ctx, q, lockedBy, id, reclaimBeforeStr)
	j, err := scanSQLiteJob(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Job{}, ErrNotClaimed
		}
		return Job{}, err
	}
	return j, nil
}

func (s *sqliteStore) MarkSucceeded(ctx context.Context, id int64, lockedBy string) error {
	return s.finish(ctx, `UPDATE jobs SET status='succeeded', last_error='', locked_at=NULL, locked_by='', finished_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id=? AND status='running' AND locked_by=?`, id, lockedBy)
}

func (s *sqliteStore) MarkRetry(ctx context.Context, id int64, lockedBy string, lastError string, runAt time.Time) error {
	return s.finish(ctx, `UPDATE jobs SET status='pending', attempts=attempts+1, last_error=?, run_at=?, locked_at=NULL, locked_by='', updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id=? AND status='running' AND locked_by=?`, lastError, runAt.UTC().Format(time.RFC3339Nano), id, lockedBy)
}

func (s *sqliteStore) MarkFailed(ctx context.Context, id int64, lockedBy string, lastError string) error {
	return s.finish(ctx, `UPDATE jobs SET status='failed', attempts=MIN(attempts+1, max_attempts), last_error=?, locked_at=NULL, locked_by='', finished_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id=? AND status='running' AND locked_by=?`, lastError, id, lockedBy)
}

// finish runs a lock-checked status update and reports ErrLockLost when no row matched.
func (s *sqliteStore) finish(ctx context.Context, query string, args ...any) error {
	res, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrLockLost
	}
	return nil
}

func (s *sqliteStore) getJob(ctx context.Context, id int64) (Job, error) {
	row := s.db.QueryRowContext(ctx, `SELECT id, type, status, payload_json, idempotency_key, attempts, max_attempts, last_error,
  run_at, locked_at, locked_by, created_at, updated_at, finished_at FROM jobs WHERE id=?`, id)
	return scanSQLiteJob(row)
}

type sqliteScanner interface{ Scan(dest ...any) error }

func scanSQLiteJob(row sqliteScanner) (Job, error) {
	var (
		j             Job
		statusStr     string
		payloadStr    string
		idem          sql.NullString
		runAtStr      sql.NullString
		lockedAtStr   sql.NullString
		createdAtStr  string
		updatedAtStr  string
		finishedAtStr sql.NullString
	)
	err := row.Scan(
		&j.ID, &j.Type, &statusStr, &payloadStr, &idem, &j.Attempts, &j.MaxAttempts, &j.LastError,
		&runAtStr, &lockedAtStr, &j.LockedBy, &createdAtStr, &updatedAtStr, &finishedAtStr,
	)
	if err != nil {
		return Job{}, err
	}
	j.Status = Status(statusStr)
	j.Payload = json.RawMessage(payloadStr)
	if idem.Valid {
		s := idem.String
		j.IdempotencyKey = &s
	}
	j.RunAt = parseNullableTime(runAtStr)
	j.LockedAt = parseNullableTime(lockedAtStr)
	if t, err := time.Parse(time.RFC3339Nano, createdAtStr); err == nil {
		j.CreatedAt = t.UTC()
	}
	if t, err := time.Parse(time.RFC3339Nano, updatedAtStr); err == nil {
		j.UpdatedAt = t.UTC()
	}
	j.FinishedAt = parseNullableTime(finishedAtStr)
	return j, nil
}

func parseNullableTime(ns sql.NullString) *time.Time {
	if !ns.Valid || ns.String == "" {
		return nil
	}
	if t, err := time.Parse(time.RFC3339Nano, ns.String); err == nil {
		tt := t.UTC()
		return &tt
	}
	if t, err := time.Parse("2006-01-02T15:04:05.000Z", ns.String); err == nil {
		tt := t.UTC()
		return &tt
	}
	return nil
}

func TestSQLite_AtomicClaimRace(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()

	ctx := context.Background()
	j, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)

	var (
		got1 Job
		got2 Job
		err1 error
		err2 error
	)

	go func() {
		defer wg.Done()
		got1, err1 = st.ClaimJob(ctx, j.ID, "w1", time.Now().Add(-time.Hour))
	}()
	go func() {
		defer wg.Done()
		got2, err2 = st.ClaimJob(ctx, j.ID, "w2", time.Now().Add(-time.Hour))
	}()

	wg.Wait()

	claimed := 0
	if err1 == nil {
		claimed++
		_ = got1
	} else if !errors.Is(err1, ErrNotClaimed) {
		t.Fatalf("unexpected err1: %v", err1)
	}
	if err2 == nil {
		claimed++
		_ = got2
	} else if !errors.Is(err2, ErrNotClaimed) {
		t.Fatalf("unexpected err2: %v", err2)
	}
	if claimed != 1 {
		t.Fatalf("expected exactly 1 claim, got %d (err1=%v err2=%v)", claimed, err1, err2)
	}
}

func TestSQLite_TTLReclaim(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()

	ctx := context.Background()
	j, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	// First claim to set running + locked_at.
	_, err = st.ClaimJob(ctx, j.ID, "w1", time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatalf("claim: %v", err)
	}

	// Make it look stuck by setting locked_at in the past.
	_, err = st.db.ExecContext(ctx, `UPDATE jobs SET locked_at=? WHERE id=?`, time.Now().Add(-24*time.Hour).UTC().Format(time.RFC3339Nano), j.ID)
	if err != nil {
		t.Fatalf("update locked_at: %v", err)
	}

	// Reclaim should succeed.
	_, err = st.ClaimJob(ctx, j.ID, "w2", time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatalf("reclaim claim: %v", err)
	}
}

func TestSQLite_RunAtFiltering(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()

	ctx := context.Background()
	future := time.Now().Add(2 * time.Hour)
	_, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{RunAt: &future})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	ids, err := st.ListRunnableIDs(ctx, 10, time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatalf("list runnable: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("expected 0 runnable ids, got %v", ids)
	}
}

func TestSQLite_IdempotencyUnique(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()

	ctx := context.Background()
	key := "abc"
	_, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{IdempotencyKey: &key})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_, err = st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{IdempotencyKey: &key})
	if err == nil {
		t.Fatalf("expected idempotency conflict error")
	}
}

// expireLock moves a running job's lock into the past so it can be reclaimed.
func (s *sqliteStore) expireLock(t *testing.T, id int64) {
	t.Helper()
	_, err := s.db.Exec(`UPDATE jobs SET locked_at=? WHERE id=?`, time.Now().Add(-24*time.Hour).UTC().Format(time.RFC3339Nano), id)
	if err != nil {
		t.Fatalf("expire lock: %v", err)
	}
}

func TestSQLite_ReclaimCountsAttempt(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()
	ctx := context.Background()

	j, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	first, err := st.ClaimJob(ctx, j.ID, "w1/a", time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if first.Attempts != 0 {
		t.Fatalf("first claim must not count an attempt, got %d", first.Attempts)
	}

	st.expireLock(t, j.ID)
	reclaimed, err := st.ClaimJob(ctx, j.ID, "w2/b", time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if reclaimed.Attempts != 1 {
		t.Fatalf("expected reclaim to count the abandoned attempt, got %d", reclaimed.Attempts)
	}
	if reclaimed.LastError == "" {
		t.Fatalf("expected last error to note the reclaim")
	}
}

func TestSQLite_StaleOwnerCannotFinalize(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()
	ctx := context.Background()

	j, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := st.ClaimJob(ctx, j.ID, "w1/a", time.Now().Add(-time.Hour)); err != nil {
		t.Fatalf("claim: %v", err)
	}
	st.expireLock(t, j.ID)
	if _, err := st.ClaimJob(ctx, j.ID, "w1/b", time.Now().Add(-time.Minute)); err != nil {
		t.Fatalf("reclaim: %v", err)
	}

	// The first claim lost its lock, even though it has the same worker id prefix.
	if err := st.MarkFailed(ctx, j.ID, "w1/a", "late"); !errors.Is(err, ErrLockLost) {
		t.Fatalf("expected ErrLockLost for stale owner, got %v", err)
	}
	if err := st.MarkSucceeded(ctx, j.ID, "w1/b"); err != nil {
		t.Fatalf("current owner must be able to finalize: %v", err)
	}
	got, err := st.getJob(ctx, j.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != StatusSucceeded {
		t.Fatalf("expected succeeded, got %s", got.Status)
	}
}

func TestSQLite_WorkerFailsJobThatKeepsAbandoningItsLock(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()
	ctx := context.Background()

	j, err := st.CreateJob(ctx, "poison", json.RawMessage(`{}`), EnqueueOptions{MaxAttempts: 2})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	// Simulate two attempts that crashed the worker before it could record an outcome.
	for i := 0; i < 2; i++ {
		if _, err := st.ClaimJob(ctx, j.ID, fmt.Sprintf("crashed/%d", i), time.Now().Add(-time.Minute)); err != nil {
			t.Fatalf("claim %d: %v", i, err)
		}
		st.expireLock(t, j.ID)
	}

	called := false
	reg := NewRegistry()
	reg.Register("poison", func(context.Context, Job) error { called = true; return nil })
	w := &Worker{Store: st, Registry: reg}
	if err := w.processJobIDCoordinated(ctx, ctx, "w1", j.ID, time.Minute, DefaultBackoff); err != nil {
		t.Fatalf("process: %v", err)
	}
	if called {
		t.Fatalf("handler must not run once attempts are exhausted")
	}
	got, err := st.getJob(ctx, j.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != StatusFailed {
		t.Fatalf("expected failed, got %s (attempts=%d)", got.Status, got.Attempts)
	}
	if got.Attempts != 2 {
		t.Fatalf("expected attempts capped at MaxAttempts=2, got %d", got.Attempts)
	}
}

func TestSQLite_WorkerEndToEndRetryThenSucceed(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()
	ctx := context.Background()

	j, err := st.CreateJob(ctx, "flaky", json.RawMessage(`{}`), EnqueueOptions{MaxAttempts: 3})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	runs := 0
	reg := NewRegistry()
	reg.Register("flaky", func(context.Context, Job) error {
		runs++
		if runs == 1 {
			panic("first run panics")
		}
		return nil
	})
	w := &Worker{Store: st, Registry: reg}
	noBackoff := func(int64) time.Duration { return -time.Second } // runnable right away

	for i := 0; i < 2; i++ {
		if err := w.runBatchCoordinated(ctx, ctx, "w1", 10, time.Minute, noBackoff); err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
	}
	got, err := st.getJob(ctx, j.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != StatusSucceeded || got.Attempts != 1 {
		t.Fatalf("expected succeeded after 1 failed attempt, got %s attempts=%d", got.Status, got.Attempts)
	}
}

func TestSQLite_ListRunnableIncludesExpiredLocks(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()
	ctx := context.Background()

	fresh, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	stuck, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	pending, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	for _, id := range []int64{fresh.ID, stuck.ID} {
		if _, err := st.ClaimJob(ctx, id, "w1/a", time.Now().Add(-time.Minute)); err != nil {
			t.Fatalf("claim %d: %v", id, err)
		}
	}
	st.expireLock(t, stuck.ID)

	ids, err := st.ListRunnableIDs(ctx, 10, time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatalf("list runnable: %v", err)
	}
	want := []int64{stuck.ID, pending.ID}
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Fatalf("expected runnable ids %v (expired lock + pending, not the fresh lock), got %v", want, ids)
	}
}

func TestSQLite_WorkerReclaimsStuckJobFromBatch(t *testing.T) {
	st, cleanup := newSQLiteStore(t)
	defer cleanup()
	ctx := context.Background()

	j, err := st.CreateJob(ctx, "demo", json.RawMessage(`{}`), EnqueueOptions{MaxAttempts: 3})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	// A worker claimed the job and crashed before recording an outcome.
	if _, err := st.ClaimJob(ctx, j.ID, "crashed/0", time.Now().Add(-time.Minute)); err != nil {
		t.Fatalf("claim: %v", err)
	}
	st.expireLock(t, j.ID)

	runs := 0
	reg := NewRegistry()
	reg.Register("demo", func(context.Context, Job) error { runs++; return nil })
	w := &Worker{Store: st, Registry: reg}

	// Go through the regular batch path (ListRunnableIDs + ClaimJob), not a direct claim.
	if err := w.runBatchCoordinated(ctx, ctx, "w2", 10, time.Minute, DefaultBackoff); err != nil {
		t.Fatalf("batch: %v", err)
	}
	if runs != 1 {
		t.Fatalf("expected the stuck job to run once, ran %d times", runs)
	}
	got, err := st.getJob(ctx, j.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != StatusSucceeded {
		t.Fatalf("expected succeeded, got %s", got.Status)
	}
	if got.Attempts != 1 {
		t.Fatalf("expected the abandoned attempt to be counted, got attempts=%d", got.Attempts)
	}
}
