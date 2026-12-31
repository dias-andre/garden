package garden_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/dias-andre/garden"
)

type status int

const (
	statusPending status = iota + 1
	statusSucceeded
	statusFailed
)

type record struct {
	status  status
	retries int
	lastErr string
}

var errStoreDown = errors.New("store down")

// memStore simulates the storage behind the hooks. Each write checks and applies
// a state transition under one lock, like a transaction: it happens entirely or
// not at all. Transitions which a correct queue never makes are recorded.
type memStore struct {
	mu         sync.Mutex
	records    map[int]record
	violations []string
	// fail makes the matching writes return errStoreDown without changing anything
	fail func(to status, id int) bool
}

func newMemStore() *memStore {
	return &memStore{records: make(map[int]record)}
}

func (s *memStore) write(id int, to record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.fail != nil && s.fail(to.status, id) {
		return errStoreDown
	}
	current, exists := s.records[id]
	valid := exists && current.status == statusPending
	if to.status == statusPending {
		valid = !exists
	}
	if !valid {
		s.violations = append(s.violations,
			fmt.Sprintf("item %d: status %d -> %d", id, current.status, to.status))
		return errors.New("invalid transition")
	}
	s.records[id] = to
	return nil
}

func (s *memStore) hooks() garden.PersistentHooks[int] {
	return garden.PersistentHooks[int]{
		CommitPending: func(_ context.Context, id int) error {
			return s.write(id, record{status: statusPending})
		},
		CommitSuccess: func(_ context.Context, id int) error {
			return s.write(id, record{status: statusSucceeded})
		},
		CommitFailed: func(_ context.Context, id int, err error, retries int) error {
			return s.write(id, record{status: statusFailed, retries: retries, lastErr: err.Error()})
		},
	}
}

func (s *memStore) setFail(fail func(status, int) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = fail
}

func (s *memStore) ids(want status) []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []int
	for id, r := range s.records {
		if r.status == want {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func (s *memStore) get(id int) record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.records[id]
}

func (s *memStore) checkTransitions(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := len(s.violations); n > 0 {
		t.Errorf("%d invalid transitions, first: %s", n, s.violations[0])
	}
}

// runs counts how many times the worker ran each item.
type runs struct {
	mu     sync.Mutex
	counts map[int]int
}

func (r *runs) add(id int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counts == nil {
		r.counts = make(map[int]int)
	}
	r.counts[id]++
	return r.counts[id]
}

func (r *runs) of(id int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counts[id]
}

func newStoreQueue(t *testing.T, workers int, h garden.PersistentHooks[int], fn func(context.Context, int) error) *garden.PersistentQueue[int] {
	t.Helper()
	q, err := garden.NewPersistentQueue(fn, workers, h)
	if err != nil {
		t.Fatalf("failed to create PersistentQueue, err: %v", err)
	}
	return q
}

func timeout(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func drain(t *testing.T, q *garden.PersistentQueue[int]) {
	t.Helper()
	if err := q.DrainAndShutdown(timeout(t)); err != nil {
		t.Fatalf("drain err: %v", err)
	}
}

// Every item must end in the right state when producers and workers compete.
func TestStore_ConcurrentProducersWithFailures(t *testing.T) {
	const producers, perProducer = 8, 250
	const retries = 2
	store, ran := newMemStore(), &runs{}

	// by id: always fails, fails once, or succeeds
	q := newStoreQueue(t, 16, store.hooks(), func(_ context.Context, id int) error {
		n := ran.add(id)
		if id%5 == 0 || (id%3 == 0 && n == 1) {
			return fmt.Errorf("item %d, run %d", id, n)
		}
		return nil
	}).WithRetries(retries)
	q.Serve(t.Context())

	var wg sync.WaitGroup
	for p := range producers {
		wg.Go(func() {
			for i := range perProducer {
				if err := q.Push(p*perProducer + i); err != nil {
					t.Errorf("push err: %v", err)
				}
			}
		})
	}
	wg.Wait()
	drain(t, q)

	for id := range producers * perProducer {
		want, wantRuns := record{status: statusSucceeded}, 1
		switch {
		case id%5 == 0:
			wantRuns = retries + 1
			want = record{statusFailed, retries, fmt.Sprintf("item %d, run %d", id, wantRuns)}
		case id%3 == 0:
			wantRuns = 2
		}
		if got := store.get(id); got != want || ran.of(id) != wantRuns {
			t.Fatalf("item %d: record=%+v runs=%d, want %+v and %d", id, got, ran.of(id), want, wantRuns)
		}
	}
	store.checkTransitions(t)
}

// The process is stopped again and again while producers are pushing. After
// restarting from the store, nothing accepted may be lost or run twice.
func TestStore_RepeatedRestarts(t *testing.T) {
	const restarts, perRun = 20, 100
	store, ran := newMemStore(), &runs{}
	worker := func(_ context.Context, id int) error {
		ran.add(id)
		time.Sleep(50 * time.Microsecond)
		return nil
	}

	next := 0
	for run := range restarts {
		q := newStoreQueue(t, 4, store.hooks(), worker)
		if err := q.Restore(store.ids(statusPending)...); err != nil {
			t.Fatalf("restore err: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		q.Serve(ctx)

		first := next
		next += perRun
		var wg sync.WaitGroup
		wg.Go(func() {
			for id := first; id < first+perRun; id++ {
				// refused items are not in the store, so they are not expected later
				if err := q.Push(id); err != nil && !errors.Is(err, garden.ErrQueueClosed) {
					t.Errorf("push err: %v", err)
				}
			}
		})

		// stop at a different point of each run, by both means
		time.Sleep(time.Duration(run%5) * 300 * time.Microsecond)
		if run%2 == 0 {
			cancel()
		}
		if err := q.Shutdown(timeout(t)); err != nil {
			t.Fatalf("shutdown err: %v", err)
		}
		cancel()
		wg.Wait()
	}

	accepted := append(store.ids(statusPending), store.ids(statusSucceeded)...)
	t.Logf("accepted=%d left for the last run=%d", len(accepted), len(store.ids(statusPending)))

	q := newStoreQueue(t, 4, store.hooks(), worker)
	if err := q.Restore(store.ids(statusPending)...); err != nil {
		t.Fatalf("restore err: %v", err)
	}
	q.Serve(t.Context())
	drain(t, q)

	if left := store.ids(statusPending); len(left) != 0 {
		t.Errorf("%d items left pending", len(left))
	}
	if got := len(store.ids(statusSucceeded)); got != len(accepted) {
		t.Errorf("succeeded=%d, want %d", got, len(accepted))
	}
	for _, id := range accepted {
		if n := ran.of(id); n != 1 {
			t.Errorf("item %d ran %d times", id, n)
		}
	}
	store.checkTransitions(t)
}

// An item which is not saved as pending must never run.
func TestStore_DownOnPush(t *testing.T) {
	store, ran := newMemStore(), &runs{}
	store.setFail(func(to status, id int) bool { return to == statusPending && id%2 == 0 })
	q := newStoreQueue(t, 4, store.hooks(), func(_ context.Context, id int) error { ran.add(id); return nil })
	q.Serve(t.Context())

	for id := range 100 {
		err := q.Push(id)
		if wantErr := id%2 == 0; errors.Is(err, errStoreDown) != wantErr {
			t.Errorf("item %d: push err=%v", id, err)
		}
	}
	drain(t, q)

	for id := range 100 {
		if want := id % 2; ran.of(id) != want {
			t.Errorf("item %d ran %d times, want %d", id, ran.of(id), want)
		}
	}
	if got := len(store.ids(statusSucceeded)); got != 50 {
		t.Errorf("succeeded=%d, want 50", got)
	}
	store.checkTransitions(t)
}

// If the result cannot be saved, the item stays pending, the error is reported
// and the item runs again after a restart.
func TestStore_DownOnResult(t *testing.T) {
	store, ran := newMemStore(), &runs{}
	store.setFail(func(to status, _ int) bool { return to != statusPending })

	var mu sync.Mutex
	var reported []int
	hooks := store.hooks()
	hooks.OnHookError = func(_ context.Context, id int, err error) {
		if !errors.Is(err, errStoreDown) {
			t.Errorf("unexpected hook error: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		reported = append(reported, id)
	}
	worker := func(_ context.Context, id int) error {
		ran.add(id)
		if id == 2 {
			return errors.New("boom")
		}
		return nil
	}

	q := newStoreQueue(t, 2, hooks, worker)
	q.Serve(t.Context())
	for id := range 3 {
		if err := q.Push(id); err != nil {
			t.Fatalf("push err: %v", err)
		}
	}
	drain(t, q)

	slices.Sort(reported)
	all := []int{0, 1, 2}
	if !slices.Equal(reported, all) || !slices.Equal(store.ids(statusPending), all) {
		t.Fatalf("reported=%v pending=%v, want %v", reported, store.ids(statusPending), all)
	}

	store.setFail(nil)
	q = newStoreQueue(t, 2, hooks, worker)
	if err := q.Restore(store.ids(statusPending)...); err != nil {
		t.Fatalf("restore err: %v", err)
	}
	q.Serve(t.Context())
	drain(t, q)

	if !slices.Equal(store.ids(statusSucceeded), []int{0, 1}) || !slices.Equal(store.ids(statusFailed), []int{2}) {
		t.Errorf("succeeded=%v failed=%v", store.ids(statusSucceeded), store.ids(statusFailed))
	}
	for _, id := range all {
		if ran.of(id) != 2 {
			t.Errorf("item %d ran %d times, want 2", id, ran.of(id))
		}
	}
	store.checkTransitions(t)
}

// Stopping between retries must not mark the item as failed. After a restart it
// gets all its retries again.
func TestStore_RestartBetweenRetries(t *testing.T) {
	store, ran := newMemStore(), &runs{}
	worker := func(_ context.Context, id int) error { ran.add(id); return errors.New("boom") }

	backingOff := make(chan struct{})
	q := newStoreQueue(t, 1, store.hooks(), worker).
		WithRetries(3).
		WithBackoff(func(int) time.Duration {
			close(backingOff)
			return time.Hour
		})
	q.Serve(t.Context())
	if err := q.Push(1); err != nil {
		t.Fatalf("push err: %v", err)
	}
	<-backingOff
	if err := q.Shutdown(timeout(t)); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
	if got := store.get(1).status; got != statusPending {
		t.Fatalf("status=%d, want pending", got)
	}

	q = newStoreQueue(t, 1, store.hooks(), worker).WithRetries(3)
	if err := q.Restore(1); err != nil {
		t.Fatalf("restore err: %v", err)
	}
	q.Serve(t.Context())
	drain(t, q)

	want := record{statusFailed, 3, "boom"}
	if got := store.get(1); got != want || ran.of(1) != 5 {
		t.Errorf("record=%+v runs=%d, want %+v and 5", got, ran.of(1), want)
	}
	store.checkTransitions(t)
}

// Documents the limit of Restore: the queue does not detect duplicates, so
// restoring items which are already queued runs them twice.
func TestStore_RestoringQueuedItemsDuplicates(t *testing.T) {
	store, ran := newMemStore(), &runs{}
	q := newStoreQueue(t, 1, store.hooks(), func(_ context.Context, id int) error { ran.add(id); return nil })
	if err := q.Push(1); err != nil {
		t.Fatalf("push err: %v", err)
	}
	if err := q.Restore(store.ids(statusPending)...); err != nil {
		t.Fatalf("restore err: %v", err)
	}
	q.Serve(t.Context())
	drain(t, q)

	if ran.of(1) != 2 {
		t.Errorf("runs=%d, want 2", ran.of(1))
	}
	// the second result is refused by the store
	if len(store.violations) != 1 {
		t.Errorf("violations=%v, want one", store.violations)
	}
}

// Stopping must leave the backlog untouched in the store, not work through it.
func TestStore_ShutdownLeavesBacklogPending(t *testing.T) {
	store, ran := newMemStore(), &runs{}
	started := make(chan struct{}, 10)
	release := make(chan struct{})
	q := newStoreQueue(t, 1, store.hooks(), func(_ context.Context, id int) error {
		ran.add(id)
		started <- struct{}{}
		<-release
		return nil
	})
	q.Serve(t.Context())
	for id := range 10 {
		if err := q.Push(id); err != nil {
			t.Fatalf("push err: %v", err)
		}
	}
	<-started

	// an expired context closes the queue without waiting for the running item
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := q.Shutdown(expired); !errors.Is(err, context.Canceled) {
		t.Errorf("shutdown err=%v", err)
	}
	close(release)
	if err := q.Shutdown(timeout(t)); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}

	if got := store.ids(statusSucceeded); !slices.Equal(got, []int{0}) {
		t.Errorf("succeeded=%v, want [0]", got)
	}
	if got := len(store.ids(statusPending)); got != 9 {
		t.Errorf("pending=%d, want 9", got)
	}
	store.checkTransitions(t)
}
