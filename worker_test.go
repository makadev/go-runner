package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type memStore struct {
	mu sync.Mutex

	job Job

	listIDs           []int64
	listErr           error
	listReclaimBefore time.Time // reclaimRunningBefore passed to ListRunnableIDs

	claimed  bool
	claimErr error
	owners   []string // lockedBy values passed to ClaimJob

	finalizeCtxErrs []error // ctx.Err() observed by Mark* calls
	lockLost        bool    // when set, Mark* return ErrLockLost

	succeeded      []int64
	markSucceedErr error
	retried        []struct {
		id    int64
		err   string
		runAt time.Time
	}
	failed []struct {
		id  int64
		err string
	}
}

func (m *memStore) CreateJob(ctx context.Context, typ string, payload json.RawMessage, opt EnqueueOptions) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.job = Job{ID: 1, Type: typ, Status: StatusPending, Payload: payload, Attempts: 0, MaxAttempts: 2}
	return m.job, nil
}

func (m *memStore) ListRunnableIDs(ctx context.Context, limit int64, reclaimRunningBefore time.Time) ([]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listReclaimBefore = reclaimRunningBefore
	if m.listErr != nil {
		return nil, m.listErr
	}
	return append([]int64(nil), m.listIDs...), nil
}

func (m *memStore) ClaimJob(ctx context.Context, id int64, lockedBy string, reclaimRunningBefore time.Time) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.claimErr != nil {
		return Job{}, m.claimErr
	}
	if m.claimed {
		return Job{}, ErrNotClaimed
	}
	m.claimed = true
	m.owners = append(m.owners, lockedBy)
	return m.job, nil
}

func (m *memStore) MarkSucceeded(ctx context.Context, id int64, lockedBy string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.finalizeCtxErrs = append(m.finalizeCtxErrs, ctx.Err())
	if m.lockLost {
		return ErrLockLost
	}
	if m.markSucceedErr != nil {
		return m.markSucceedErr
	}
	m.succeeded = append(m.succeeded, id)
	return nil
}

func (m *memStore) MarkRetry(ctx context.Context, id int64, lockedBy string, lastError string, runAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.finalizeCtxErrs = append(m.finalizeCtxErrs, ctx.Err())
	if m.lockLost {
		return ErrLockLost
	}
	m.retried = append(m.retried, struct {
		id    int64
		err   string
		runAt time.Time
	}{id: id, err: lastError, runAt: runAt})
	return nil
}

func (m *memStore) MarkFailed(ctx context.Context, id int64, lockedBy string, lastError string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.finalizeCtxErrs = append(m.finalizeCtxErrs, ctx.Err())
	if m.lockLost {
		return ErrLockLost
	}
	m.failed = append(m.failed, struct {
		id  int64
		err string
	}{id: id, err: lastError})
	return nil
}

func TestWorker_SuccessMarksSucceeded(t *testing.T) {
	ms := &memStore{listIDs: []int64{1}}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return nil })
	ms.job = Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2}

	w := &Worker{
		Store:           ms,
		Registry:        reg,
		ProcessInterval: time.Hour,
		BatchSize:       10,
		LockTTL:         time.Minute,
	}

	ctx := context.Background()
	_ = w.processJobIDCoordinated(ctx, ctx, "w1", 1, time.Minute, DefaultBackoff)

	if len(ms.succeeded) != 1 || ms.succeeded[0] != 1 {
		t.Fatalf("expected MarkSucceeded(1), got %+v", ms.succeeded)
	}
}

func TestWorker_FailureRetriesThenFails(t *testing.T) {
	ms := &memStore{listIDs: []int64{1}}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return context.DeadlineExceeded })
	ms.job = Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2}

	w := &Worker{
		Store:    ms,
		Registry: reg,
		LockTTL:  time.Minute,
		Backoff:  func(attempts int64) time.Duration { return 123 * time.Millisecond },
	}

	soft := context.Background()
	hard := context.Background()

	// First failure -> retry
	before := time.Now().UTC()
	if err := w.processJobIDCoordinated(soft, hard, "w1", 1, time.Minute, w.Backoff); err != nil {
		t.Fatalf("expected nil error on retry path, got %v", err)
	}
	if len(ms.retried) != 1 {
		t.Fatalf("expected 1 retry, got %d", len(ms.retried))
	}
	// Verify backoff wiring: runAt should be ~now+123ms.
	expectedRunAt := before.Add(123 * time.Millisecond)
	if diff := ms.retried[0].runAt.Sub(expectedRunAt); diff < -50*time.Millisecond || diff > 50*time.Millisecond {
		t.Fatalf("retry runAt off by %v (expected ~%v, got %v)", diff, expectedRunAt, ms.retried[0].runAt)
	}

	// Pretend attempts already incremented in storage, then next run fails terminally.
	ms.mu.Lock()
	ms.claimed = false
	ms.job.Attempts = 1
	ms.mu.Unlock()
	if err := w.processJobIDCoordinated(soft, hard, "w1", 1, time.Minute, w.Backoff); err != nil {
		t.Fatalf("expected nil error on terminal fail path, got %v", err)
	}

	if len(ms.failed) != 1 {
		t.Fatalf("expected 1 failed, got %d", len(ms.failed))
	}
}

func TestWorker_HardCtxCancelsHandler(t *testing.T) {
	ms := &memStore{}
	reg := NewRegistry()

	done := make(chan struct{})
	reg.Register("block", func(ctx context.Context, j Job) error {
		close(done)
		<-ctx.Done()
		return ctx.Err()
	})

	ms.job = Job{ID: 1, Type: "block", Attempts: 0, MaxAttempts: 10}

	w := &Worker{
		Store:    ms,
		Registry: reg,
		LockTTL:  time.Minute,
		Backoff:  func(attempts int64) time.Duration { return 0 },
	}

	soft := context.Background()
	hard, cancelHard := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		errCh <- w.processJobIDCoordinated(soft, hard, "w1", 1, time.Minute, w.Backoff)
	}()

	<-done
	cancelHard()

	select {
	case <-time.After(2 * time.Second):
		t.Fatalf("worker did not return after hard ctx cancel")
	case err := <-errCh:
		// Handler returns context.Canceled -> failOrRetry marks retry; expect nil from failOrRetry.
		if err != nil {
			t.Fatalf("expected nil error after hard cancel, got %v", err)
		}
	}
}

func TestWorker_RunCoordinated(t *testing.T) {
	ms := &memStore{
		listIDs: []int64{1},
		job:     Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2},
	}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return nil })

	w := &Worker{
		Store:           ms,
		Registry:        reg,
		ProcessInterval: time.Hour, // long interval so only the immediate first batch runs
		BatchSize:       10,
		LockTTL:         time.Minute,
	}

	softCtx, softCancel := context.WithCancel(context.Background())
	hardCtx := context.Background()

	done := make(chan struct{})
	go func() {
		w.RunCoordinated(softCtx, hardCtx)
		close(done)
	}()

	// Give worker time to process the immediate batch, then stop.
	time.Sleep(100 * time.Millisecond)
	softCancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("RunCoordinated did not return after soft cancel")
	}

	ms.mu.Lock()
	defer ms.mu.Unlock()
	if len(ms.succeeded) != 1 || ms.succeeded[0] != 1 {
		t.Fatalf("expected MarkSucceeded(1), got %+v", ms.succeeded)
	}
}

func TestWorker_RunBatchSoftCtxStopsMidBatch(t *testing.T) {
	softCtx, softCancel := context.WithCancel(context.Background())

	callCount := 0
	ms := &memStore{
		listIDs: []int64{1, 2, 3},
		job:     Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2},
	}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error {
		callCount++
		softCancel() // cancel after first job
		return nil
	})

	w := &Worker{
		Store:    ms,
		Registry: reg,
		LockTTL:  time.Minute,
	}

	_ = w.runBatchCoordinated(softCtx, context.Background(), "w1", 3, time.Minute, DefaultBackoff)

	if callCount != 1 {
		t.Fatalf("expected handler called once before soft cancel, got %d", callCount)
	}
}

func TestWorker_ClaimJobError(t *testing.T) {
	dbErr := errors.New("db connection lost")
	ms := &memStore{
		listIDs:  []int64{1},
		job:      Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2},
		claimErr: dbErr,
	}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return nil })

	w := &Worker{
		Store:    ms,
		Registry: reg,
		LockTTL:  time.Minute,
	}

	err := w.processJobIDCoordinated(context.Background(), context.Background(), "w1", 1, time.Minute, DefaultBackoff)
	if !errors.Is(err, dbErr) {
		t.Fatalf("expected db error, got %v", err)
	}
}

func TestWorker_RunCoordinatedNilGuards(t *testing.T) {
	ctx := context.Background()

	// nil worker
	var w *Worker
	done := make(chan struct{})
	go func() {
		w.RunCoordinated(ctx, ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("nil worker RunCoordinated did not return")
	}

	// nil store
	w = &Worker{}
	done = make(chan struct{})
	go func() {
		w.RunCoordinated(ctx, ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("nil store RunCoordinated did not return")
	}

	// nil registry
	w = &Worker{Store: &memStore{}}
	done = make(chan struct{})
	go func() {
		w.RunCoordinated(ctx, ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("nil registry RunCoordinated did not return")
	}
}

func TestWorker_ErrNotClaimedSkips(t *testing.T) {
	ms := &memStore{
		listIDs: []int64{1},
		job:     Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2},
		claimed: true, // already claimed
	}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return nil })

	w := &Worker{Store: ms, Registry: reg, LockTTL: time.Minute}
	err := w.processJobIDCoordinated(context.Background(), context.Background(), "w1", 1, time.Minute, DefaultBackoff)
	if err != nil {
		t.Fatalf("expected nil (skip), got %v", err)
	}
	if len(ms.succeeded) != 0 {
		t.Fatalf("expected no succeeded calls, got %d", len(ms.succeeded))
	}
}

func TestWorker_MaxAttemptsExceeded(t *testing.T) {
	ms := &memStore{
		listIDs: []int64{1},
		job:     Job{ID: 1, Type: "demo", Attempts: 5, MaxAttempts: 5},
	}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return nil })

	w := &Worker{Store: ms, Registry: reg, LockTTL: time.Minute}
	err := w.processJobIDCoordinated(context.Background(), context.Background(), "w1", 1, time.Minute, DefaultBackoff)
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if len(ms.failed) != 1 {
		t.Fatalf("expected 1 MarkFailed, got %d", len(ms.failed))
	}
	if ms.failed[0].err != "max attempts exceeded" {
		t.Fatalf("expected 'max attempts exceeded', got %q", ms.failed[0].err)
	}
}

func TestWorker_MarkSucceededError(t *testing.T) {
	msErr := errors.New("disk full")
	ms := &memStore{
		listIDs:        []int64{1},
		job:            Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2},
		markSucceedErr: msErr,
	}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return nil })

	w := &Worker{Store: ms, Registry: reg, LockTTL: time.Minute}
	err := w.processJobIDCoordinated(context.Background(), context.Background(), "w1", 1, time.Minute, DefaultBackoff)
	if !errors.Is(err, msErr) {
		t.Fatalf("expected disk full error, got %v", err)
	}
}

func TestWorker_ListRunnableIDsError(t *testing.T) {
	listErr := errors.New("connection refused")
	ms := &memStore{listErr: listErr}
	reg := NewRegistry()

	w := &Worker{Store: ms, Registry: reg, LockTTL: time.Minute}
	err := w.runBatchCoordinated(context.Background(), context.Background(), "w1", 10, time.Minute, DefaultBackoff)
	if !errors.Is(err, listErr) {
		t.Fatalf("expected list error, got %v", err)
	}
}

func TestWorker_BatchPropagatesProcessError(t *testing.T) {
	dbErr := errors.New("db exploded")
	ms := &memStore{
		listIDs:  []int64{1, 2},
		job:      Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2},
		claimErr: dbErr,
	}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return nil })

	w := &Worker{Store: ms, Registry: reg, LockTTL: time.Minute}
	err := w.runBatchCoordinated(context.Background(), context.Background(), "w1", 10, time.Minute, DefaultBackoff)
	if !errors.Is(err, dbErr) {
		t.Fatalf("expected db error propagated from batch, got %v", err)
	}
}

func TestWorker_HandlerPanicIsRecoveredAndRetried(t *testing.T) {
	ms := &memStore{job: Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 3}}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { panic("kaboom") })

	w := &Worker{Store: ms, Registry: reg}
	ctx := context.Background()
	if err := w.processJobIDCoordinated(ctx, ctx, "w1", 1, time.Minute, DefaultBackoff); err != nil {
		t.Fatalf("expected nil error after recovered panic, got %v", err)
	}

	ms.mu.Lock()
	defer ms.mu.Unlock()
	if len(ms.retried) != 1 {
		t.Fatalf("expected 1 retry after panic, got %d", len(ms.retried))
	}
	if ms.retried[0].err != "runner: panic: kaboom" {
		t.Fatalf("unexpected last error %q", ms.retried[0].err)
	}
}

func TestWorker_HardCancelFinalizesWithLiveContextAndRetriesNow(t *testing.T) {
	ms := &memStore{job: Job{ID: 1, Type: "block", Attempts: 0, MaxAttempts: 10}}
	reg := NewRegistry()
	started := make(chan struct{})
	reg.Register("block", func(ctx context.Context, j Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})

	w := &Worker{Store: ms, Registry: reg, Backoff: func(int64) time.Duration { return time.Hour }}
	hard, cancelHard := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.processJobIDCoordinated(context.Background(), hard, "w1", 1, time.Minute, w.Backoff)
	}()
	<-started
	before := time.Now().UTC()
	cancelHard()
	if err := <-errCh; err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	ms.mu.Lock()
	defer ms.mu.Unlock()
	if len(ms.retried) != 1 {
		t.Fatalf("expected 1 retry, got %d", len(ms.retried))
	}
	if ms.finalizeCtxErrs[0] != nil {
		t.Fatalf("finalize context was already cancelled: %v", ms.finalizeCtxErrs[0])
	}
	if d := ms.retried[0].runAt.Sub(before); d > time.Minute {
		t.Fatalf("expected immediate retry on shutdown, got runAt %v after cancel", d)
	}
}

func TestWorker_WrappedErrNotClaimedSkips(t *testing.T) {
	ms := &memStore{claimErr: fmt.Errorf("store: %w", ErrNotClaimed)}
	reg := NewRegistry()
	w := &Worker{Store: ms, Registry: reg}
	ctx := context.Background()
	if err := w.processJobIDCoordinated(ctx, ctx, "w1", 1, time.Minute, DefaultBackoff); err != nil {
		t.Fatalf("expected wrapped ErrNotClaimed to be skipped, got %v", err)
	}
}

func TestWorker_LockLostIsNotAnError(t *testing.T) {
	ms := &memStore{
		listIDs:  []int64{1},
		job:      Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2},
		lockLost: true,
	}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return nil })
	w := &Worker{Store: ms, Registry: reg}
	ctx := context.Background()
	if err := w.runBatchCoordinated(ctx, ctx, "w1", 10, time.Minute, DefaultBackoff); err != nil {
		t.Fatalf("expected nil error on lost lock, got %v", err)
	}
}

func TestWorker_LockOwnerIsUniquePerClaim(t *testing.T) {
	ms := &memStore{job: Job{ID: 1, Type: "demo", Attempts: 0, MaxAttempts: 2}}
	reg := NewRegistry()
	reg.Register("demo", func(ctx context.Context, j Job) error { return nil })
	w := &Worker{Store: ms, Registry: reg}
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		ms.mu.Lock()
		ms.claimed = false
		ms.mu.Unlock()
		_ = w.processJobIDCoordinated(ctx, ctx, "w1", 1, time.Minute, DefaultBackoff)
	}

	ms.mu.Lock()
	defer ms.mu.Unlock()
	if len(ms.owners) != 2 {
		t.Fatalf("expected 2 claims, got %d", len(ms.owners))
	}
	if ms.owners[0] == ms.owners[1] {
		t.Fatalf("expected distinct lock owners, got %q twice", ms.owners[0])
	}
	for _, o := range ms.owners {
		if !strings.HasPrefix(o, "w1/") {
			t.Fatalf("expected lock owner prefixed with worker id, got %q", o)
		}
	}
}

func TestWorker_ListRunnableIDsGetsReclaimCutoff(t *testing.T) {
	ms := &memStore{}
	w := &Worker{Store: ms, Registry: NewRegistry()}

	before := time.Now().UTC()
	if err := w.runBatchCoordinated(context.Background(), context.Background(), "w1", 10, time.Hour, DefaultBackoff); err != nil {
		t.Fatalf("batch: %v", err)
	}
	after := time.Now().UTC()

	// Stuck running jobs must be listed once their lock is older than LockTTL.
	got := ms.listReclaimBefore
	if got.Before(before.Add(-time.Hour)) || got.After(after.Add(-time.Hour)) {
		t.Fatalf("expected reclaim cutoff of now-LockTTL (%v..%v), got %v", before.Add(-time.Hour), after.Add(-time.Hour), got)
	}
}
