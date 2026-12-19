# Changelog

## v1.2.0

This release changes the `Storage` interface again: `ListRunnableIDs` takes a new parameter.
Existing `Storage` implementations must be updated (see "Upgrading" below).

Although this is a minor release, it is breaking for `Storage` implementations. It is released
as v1.2.0 rather than v2 because the change fixes stuck jobs never being reclaimed; code that only
enqueues and processes jobs (`Queue`, `Worker`, `Scheduler`, `Registry`) needs no changes, except
inline mode with a future `RunAt` (see "Changed").

### Changed

- **Breaking for `Storage` implementations:** `ListRunnableIDs` takes a `reclaimRunningBefore` time and
  must also return `running` jobs whose lock is older than it. Workers only claim listed jobs, so before
  this change a job whose worker crashed was never reclaimed and stayed `running` forever.
- Inline mode: `Queue.Enqueue` returns an error and creates no job when `EnqueueOptions.RunAt` is in
  the future. Before, the job ran immediately and `RunAt` was ignored.

### Fixed

- README quickstart: `hardCtx` was derived from `softCtx` with `context.WithTimeout`, so it was cancelled
  together with the soft shutdown (no grace period) and expired 30s after start, cancelling every later job.
  The example now cancels `hardCtx` a grace period after the soft shutdown and waits for the worker.
- A zero-value `Registry` is usable; `Register` on `&Registry{}` panicked with a nil map before.
- A `nil` payload is stored as `{}` (like an empty payload) instead of JSON `null`.
- Storage contract: `MarkFailed` should not raise `attempts` above `max_attempts`. A job whose last
  attempt was counted by a reclaim used to end with `attempts = max_attempts + 1`. The SQLite reference
  store uses `MIN(attempts + 1, max_attempts)`; existing stores keep working without this change.

### Upgrading

1. Add a `reclaimRunningBefore time.Time` parameter to `ListRunnableIDs` and also return `running` jobs
   whose lock expired, for example
   `WHERE (status = 'pending' AND (run_at IS NULL OR run_at <= now)) OR (status = 'running' AND locked_at <= ?)`.
2. Optional: cap `attempts` in `MarkFailed`, for example `attempts = MIN(attempts + 1, max_attempts)`.

## v1.1.0

This release changes the `Storage` interface. Existing `Storage` implementations must be
updated (see "Upgrading" below).

### Changed

- **Breaking for `Storage` implementations:** `MarkSucceeded`, `MarkRetry` and `MarkFailed` take
  the `lockedBy` value of the claim and must only update a job that is still `running` and locked by it.
  Otherwise they must return the new `ErrLockLost`. This stops a worker whose lock expired from
  overwriting the outcome of a job that was reclaimed by another worker.
- **Storage contract:** `ClaimJob` must increment `attempts` when it reclaims a stuck `running` job.
  A job that crashes its worker now ends up `failed` after `MaxAttempts` instead of looping forever.
- Lock owners are unique per claim (`<WorkerID>/<random token>`), so ownership checks also work when
  several workers share a `WorkerID`.
- On hard shutdown the job outcome is written with a context detached from `hardCtx` (bounded by the
  new `Worker.FinalizeTimeout` / `Queue.FinalizeTimeout`, default 10s). Previously the write failed
  with `context.Canceled` and the job stayed `running` until `LockTTL` expired. A handler interrupted
  by the hard shutdown is retried immediately instead of after the backoff delay.
- `ErrNotClaimed` and `ErrLockLost` are matched with `errors.Is`, so stores may wrap them.
- Minimum Go version is 1.26; CI tests Go 1.26 and 1.27.

### Added

- Panics in job handlers (`Registry.Handle`) and scheduled tasks are recovered and reported as
  `*PanicError` (panic value and stack trace). Worker jobs are retried like any other failure.
- `ErrLockLost`, `PanicError`, `DefaultFinalizeTimeout`, `Worker.FinalizeTimeout`, `Queue.FinalizeTimeout`.
- CI: `gofmt`, `go vet`, `go mod tidy` check, race detector and `govulncheck`.
  `make check` and `make vulncheck` run the same checks locally.

### Upgrading

1. Add a `lockedBy string` parameter to `MarkSucceeded`, `MarkRetry` and `MarkFailed` and add
   `AND status = 'running' AND locked_by = ?` to their `UPDATE` statements. When no row was affected,
   return `runner.ErrLockLost`.
2. In `ClaimJob`, increment `attempts` when the claimed row was `running` (a reclaim), for example
   `attempts = attempts + CASE WHEN status = 'running' THEN 1 ELSE 0 END`.
3. If you read `locked_by` elsewhere: it now contains `<WorkerID>/<token>` instead of the bare `WorkerID`.

See `sqlite_integration_test.go` for a complete reference implementation.
