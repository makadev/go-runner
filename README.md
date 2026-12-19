## runner

`runner` is a small Go library for **database-backed background jobs** plus an in-process **scheduler** for periodic tasks.

- **Durable jobs**: enqueue into your database, process with one or more workers.
- **DB-agnostic**: you implement a small `runner.Storage` interface.
- **Inline mode**: run jobs immediately after enqueue (useful for tests/dev).
- **Scheduler**: periodic tasks that can enqueue durable jobs (schedules are not persisted).

### Install

```bash
go get github.com/makadev/go-runner@latest
```

Examples below assume `import "github.com/makadev/go-runner"`.

### Quickstart

```go
ctx := context.Background()
store := mydb.NewStore(db) // implements runner.Storage

reg := runner.NewRegistry()
reg.Register("demo.echo", func(ctx context.Context, j runner.Job) error {
	// decode j.Payload, do work
	return nil
})

q := &runner.Queue{
	Store:    store,
	Registry: reg,   // only required when Inline=true
	Inline:   false, // true in tests/dev if desired
}

w := &runner.Worker{
	Store:           store,
	Registry:        reg,
	WorkerID:        "worker-1",
	ProcessInterval: 10 * time.Second,
	BatchSize:       10,
	LockTTL:         15 * time.Minute,
}

// Soft shutdown: stop claiming/starting new jobs.
softCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
defer stop()

// Hard shutdown: cancel in-flight job work 30s after the soft shutdown started.
// Do not derive hardCtx from softCtx (it would be cancelled together with it) and do not
// use context.WithTimeout (its timer starts now, not at shutdown).
hardCtx, cancelHard := context.WithCancel(ctx)
defer cancelHard()
context.AfterFunc(softCtx, func() { time.AfterFunc(30*time.Second, cancelHard) })

// RunCoordinated processes a batch immediately on start (it does not wait for the first tick)
// and returns after the soft shutdown, once the in-flight job has finished.
done := make(chan struct{})
go func() {
	defer close(done)
	w.RunCoordinated(softCtx, hardCtx)
}()

_, _ = q.Enqueue(ctx, "demo.echo", map[string]any{"msg": "hello"}, runner.EnqueueOptions{})

<-done // wait for the worker before exiting, or the in-flight job is cut off
```

### Job lifecycle

A job is `pending` until a worker claims it, `running` while its handler runs, and ends as `succeeded`
or `failed`. `attempts` counts the attempts that did not succeed; a job runs at most `MaxAttempts` times.

| Job state | Event | New state | `attempts` |
|---|---|---|---|
| (new) | `Queue.Enqueue` | `pending` (runnable once `RunAt` is reached) | 0 |
| `pending` | a worker claims it | `running` | unchanged |
| `running` | handler returns `nil` | `succeeded` | unchanged |
| `running` | handler returns an error or panics, attempts left | `pending`, runs again after `Worker.Backoff` | +1 |
| `running` | handler returns an error or panics, no attempts left | `failed` | +1 |
| `running` | lock older than `LockTTL` (worker crashed), another worker reclaims it | `running` | +1 |
| `running` (reclaimed) | no attempts left after the reclaim | `failed`, handler is not run | unchanged (capped at `MaxAttempts`) |

In inline mode a handler error marks the job `failed` right away. A handler interrupted by the hard
shutdown is retried without backoff (see "Shutdown" below).

### Options and defaults

- **`EnqueueOptions.MaxAttempts`**: when `MaxAttempts <= 0`, runner defaults it to **8**.
- **Inline mode**: when `Queue.Inline=true`, runner attempts the job **once** immediately after enqueue.
  If the handler returns an error, the job is marked **failed** right away (no retry/backoff loop in inline mode).
  `Enqueue` returns an error (and creates no job) when `EnqueueOptions.RunAt` is in the future.
- **Payload**: a `nil` or empty payload is stored as `{}`.
- **Concurrency**: a `Worker` runs one job at a time. On every `ProcessInterval` tick (and once on start) it
  lists up to `BatchSize` runnable jobs and processes them one after the other, so a single worker handles at
  most `BatchSize` jobs per interval. To process jobs in parallel, run several `Worker`s, in one process or
  in many; `ClaimJob` ensures that each job is claimed by only one of them.
- **`Worker.WorkerID`**: when empty, runner uses `"worker"`. The lock owner stored with a claim is
  `<WorkerID>/<random token>` and unique per claim, so a worker whose lock expired cannot overwrite
  the outcome of a job that was reclaimed in the meantime (even when several workers share an ID).
- **Panics**: a panicking handler or scheduled task is recovered and reported as `*runner.PanicError`
  (with stack trace). In worker mode the job is retried like any other failure; it does not crash the process.
- **Shutdown**: the outcome of a job (`MarkSucceeded`/`MarkRetry`/`MarkFailed`) is written with a context
  that is not cancelled by `hardCtx`, bounded by `Worker.FinalizeTimeout` (default 10s). A handler interrupted
  by the hard shutdown is rescheduled to run again immediately (it still counts as an attempt).
- **Retries/backoff**: on handler error in worker mode, runner schedules a retry via `Storage.MarkRetry` using `Worker.Backoff`.
  When `Worker.Backoff` is nil, runner uses `DefaultBackoff`: 1m, 5m, 15m, 1h, then 6h for all subsequent retries.

```go
// Example: override retry backoff.
w.Backoff = func(attempts int64) time.Duration {
	if attempts < 3 {
		return 10 * time.Second
	}
	return time.Minute
}
```

### Scheduler quickstart

```go
s := &runner.Scheduler{}
s.Register(runner.Schedule{
	Name:      "demo.tick",
	Every:     1 * time.Minute,
	RunOnBoot: true,
	Task: func(ctx context.Context) error {
		_, err := q.Enqueue(ctx, "demo.echo", map[string]any{"msg": "scheduled"}, runner.EnqueueOptions{})
		return err
	},
})
go s.Run(softCtx)
```

### Storage contract (important)

The `runner.Storage` interface is the portability boundary. Implementations **must** satisfy:

- **Runnable jobs**: `ListRunnableIDs` must return the jobs `ClaimJob` can claim now: `pending` jobs that are due
  (`run_at IS NULL OR run_at <= now`) **and** `running` jobs with `locked_at <= reclaimRunningBefore`.
  Workers only try to claim listed jobs, so a stuck job that is not listed is never reclaimed.
- **Atomic claim**: `ClaimJob` must ensure only one worker can claim a given job.
- **TTL reclaim**: `ClaimJob` must allow reclaiming stuck `running` jobs where `locked_at <= reclaimRunningBefore`.
  When it reclaims a job it must **increment attempts**: the previous attempt never finished (crash, OOM, kill)
  and counts as failed. Otherwise a job that reliably kills its worker would be retried forever.
- **Lock owner**: `ClaimJob` stores `lockedBy`. `MarkSucceeded`, `MarkRetry` and `MarkFailed` must only update
  the job while it is `running` and `locked_by = lockedBy`; otherwise they must leave it unchanged and return
  `runner.ErrLockLost`.
- **Attempts accounting**: `MarkRetry` and `MarkFailed` must increment attempts (attempts live in storage).
  `MarkFailed` should not raise attempts above `max_attempts` (for example `MIN(attempts + 1, max_attempts)`,
  `LEAST(...)` in Postgres): when a reclaim already counted the last attempt, the job is failed without running again.
- **Errors**: returned errors may be wrapped; runner checks `ErrNotClaimed`/`ErrLockLost` with `errors.Is`.
- **Idempotency**: when `EnqueueOptions.IdempotencyKey` is provided, `CreateJob` must enforce uniqueness.
- **Semantics**: this is **at-least-once** delivery; handlers must be idempotent.

### SQLite schema (reference)

```sql
PRAGMA foreign_keys = ON;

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
```

### SQLite `Storage` implementation (sketch)

This outlines a `database/sql` + `modernc.org/sqlite` implementation of `runner.Storage`. The method bodies
only describe the SQL in comments and do not compile as they are. For a complete, tested implementation to
copy from, see the `sqliteStore` type in [`sqlite_integration_test.go`](sqlite_integration_test.go).

```go
type SQLiteStore struct{ DB *sql.DB }

func (s SQLiteStore) CreateJob(ctx context.Context, typ string, payload json.RawMessage, opt runner.EnqueueOptions) (runner.Job, error) {
	// INSERT ... RETURNING job columns (enforce idempotency key uniqueness in DB)
}

func (s SQLiteStore) ListRunnableIDs(ctx context.Context, limit int64, reclaimRunningBefore time.Time) ([]int64, error) {
	// SELECT id FROM jobs
	// WHERE (status='pending' AND (run_at IS NULL OR run_at<=now))
	//    OR (status='running' AND locked_at<=reclaimRunningBefore)  -- stuck jobs to reclaim
	// ORDER BY id ASC LIMIT ?
}

func (s SQLiteStore) ClaimJob(ctx context.Context, id int64, lockedBy string, reclaimRunningBefore time.Time) (runner.Job, error) {
	// UPDATE jobs SET status='running', locked_by=?, locked_at=now,
	//   attempts = attempts + CASE WHEN status='running' THEN 1 ELSE 0 END  -- reclaim counts an attempt
	// WHERE id=? AND (status='pending' OR (status='running' AND locked_at<=reclaimBefore)) RETURNING ...
	// If no rows updated/returned: return runner.ErrNotClaimed
}

// All Mark* updates add: WHERE id=? AND status='running' AND locked_by=?
// If no row was affected: return runner.ErrLockLost
func (s SQLiteStore) MarkSucceeded(ctx context.Context, id int64, lockedBy string) error {
	// UPDATE status='succeeded', clear lock, finished_at=...
	return nil
}
func (s SQLiteStore) MarkRetry(ctx context.Context, id int64, lockedBy string, lastError string, runAt time.Time) error {
	// UPDATE status='pending', attempts=attempts+1, run_at=..., clear lock
	return nil
}
func (s SQLiteStore) MarkFailed(ctx context.Context, id int64, lockedBy string, lastError string) error {
	// UPDATE status='failed', attempts=MIN(attempts+1, max_attempts), finished_at=..., clear lock
	return nil
}
```

### Postgres reference (docs-only)

If you’re implementing `runner.Storage` on Postgres, your schema will typically look like this:

```sql
CREATE TABLE jobs (
  id BIGSERIAL PRIMARY KEY,
  type TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  idempotency_key TEXT NULL,
  attempts BIGINT NOT NULL DEFAULT 0,
  max_attempts BIGINT NOT NULL DEFAULT 8,
  last_error TEXT NOT NULL DEFAULT '',
  run_at TIMESTAMPTZ NULL,
  locked_at TIMESTAMPTZ NULL,
  locked_by TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at TIMESTAMPTZ NULL
);

CREATE INDEX jobs_runnable_idx ON jobs (status, run_at, id);
CREATE INDEX jobs_lockedat_idx ON jobs (locked_at);

CREATE UNIQUE INDEX jobs_idempotency_uidx
  ON jobs (idempotency_key)
  WHERE idempotency_key IS NOT NULL;
```

`ListRunnableIDs` selects the same jobs `ClaimJob` accepts: due `pending` jobs and `running` jobs
with `locked_at <= reclaimRunningBefore`. For atomic claim + TTL reclaim, implement `ClaimJob` with a single statement such as `UPDATE ... WHERE ... RETURNING ...` (or `SELECT ... FOR UPDATE SKIP LOCKED`), and return `runner.ErrNotClaimed` when nothing is claimed.

### Limitations / non-goals (v1)

- **No exactly-once guarantees** (at-least-once).
- **No persisted schedules** (scheduler is in-process only).
- **No priorities** (the example schemas/processors are FIFO by ID).
- **No heartbeat/lock extension** (set `LockTTL` to exceed your worst-case handler runtime).
