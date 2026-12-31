package garden_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dias-andre/garden"
)

func TestQueue_PushPop(t *testing.T) {
	q := garden.NewQueue[int](func(_ context.Context, item int) error { return nil }, 1)
	_ = q.Push(1)
	_ = q.Push(2)
	_ = q.Push(3)
	got, ok := q.Pop()
	if !ok || got != 1 {
		t.Fatalf("expected (1, true), got (%d, %v)", got, ok)
	}
}

func TestQueue_NoDuplicateProcessing(t *testing.T) {
	const numItems = 10_000
	const numWorkers = 8

	var mu sync.Mutex
	seen := make(map[int]int)
	q := garden.NewQueue[int](func(_ context.Context, item int) error {
		mu.Lock()
		seen[item]++
		mu.Unlock()
		return nil
	}, numWorkers)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q.Serve(ctx)

	for i := range numItems {
		_ = q.Push(i)
	}

	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		count := len(seen)
		mu.Unlock()
		if count == numItems {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timeout: only %d of %d items were processed", count, numItems)
		case <-time.After(10 * time.Millisecond):

		}
	}

	mu.Lock()
	defer mu.Unlock()
	for i := range numItems {
		if seen[i] != 1 {
			t.Errorf("item %d was processed %d times (expected 1)", i, seen[i])
		}
	}
}

func TestQueue_GracefulShutdown(t *testing.T) {
	var processed atomic.Int64

	q := garden.NewQueue(func(_ context.Context, item int) error {
		processed.Add(1)
		time.Sleep(5 * time.Millisecond)
		return nil
	}, 4)
	ctx, cancel := context.WithCancel(context.Background())
	q.Serve(ctx)

	for i := range 50 {
		_ = q.Push(i)
	}
	time.Sleep(20 * time.Millisecond) // let some items process
	cancel()

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelShutdown()
	if err := q.Shutdown(shutdownCtx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown() did not return - possible deadlock or goroutine leak")
		}
		t.Fatalf("Failed to run shutdown: %v", err)
	}

	t.Logf("processed items before shutdown: %d", processed.Load())
}

func TestQueue_RateLimit(t *testing.T) {
	var processedCount atomic.Int64

	q := garden.NewQueue(func(_ context.Context, item int) error {
		processedCount.Add(1)
		return nil
	}, 5).WithRateLimit(10, time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	q.Serve(ctx)
	totalJobs := 20
	for i := range totalJobs {
		_ = q.Push(i)
	}

	start := time.Now()

	if err := q.DrainAndShutdown(ctx); err != nil {
		t.Fatalf("failed to wait queue processing: %v", err)
	}

	elapsed := time.Since(start)

	if processedCount.Load() != int64(totalJobs) {
		t.Errorf("expected %d processed items, got %d", totalJobs, processedCount.Load())
	}

	minExpectedDuration := 1 * time.Second
	if elapsed < minExpectedDuration {
		t.Errorf("process too fast: expected duration: %v, got: %v", minExpectedDuration, elapsed)
	}

	t.Logf("elapsed time: %v", elapsed)
}

func TestQueue_RetryBackoffDeadLetter(t *testing.T) {
	var deadletter []int
	var retries int
	processedMap := make(map[int]int)

	var mu sync.Mutex
	q := garden.NewQueue[int](func(_ context.Context, item int) error {
		mu.Lock()
		processedMap[item] = processedMap[item] + 1
		mu.Unlock()
		if item%2 == 0 {
			return errors.New("even number")
		}
		return nil
	}, 2).WithRetries(2).
		WithBackoff(func(_ int) time.Duration {
			return 500 * time.Millisecond
		}).
		OnDeadLetter(func(item int, err error, n int) {
			retries = n
			deadletter = append(deadletter, item)
		})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	q.Serve(ctx)

	start := time.Now()
	_ = q.Push(1)
	_ = q.Push(2)
	_ = q.Push(3)

	if err := q.DrainAndShutdown(ctx); err != nil {
		t.Fatalf("failed to wait queue processing: %v", err)
	}

	elapsed := time.Since(start)
	minExpectedDuration := 1 * time.Second
	if elapsed < minExpectedDuration {
		t.Fatalf("item processing too fast: expected duration: %v, got %v", minExpectedDuration, elapsed)
	}
	t.Logf("OK: item processing time: %v", elapsed)
	for _, item := range deadletter {
		if item%2 != 0 {
			t.Errorf("item %d in dead letter is not a even number, dead letter size: %d", item, len(deadletter))
		}
	}

	for item, count := range processedMap {
		if item%2 == 0 && count != 3 {
			t.Errorf("even item %d was processed %d times, expected 3", item, count)
		}
		if item%2 != 0 && count != 1 {
			t.Errorf("odd item %d was processed %d times, expected exactly 1 (no retries)", item, count)
		}
	}

	if retries != 2 {
		t.Errorf("OnDeadLetter got %d retries, want 2", retries)
	}

	if len(deadletter) != 1 {
		t.Errorf("expected 1 item in dead letter, got %d", len(deadletter))
	}
	if len(deadletter) > 0 && deadletter[0] != 2 {
		t.Errorf("expected item 2 in dead letter, got %v", deadletter)
	}
}

func TestQueue_DrainAfterRejectedPush(t *testing.T) {
	release := make(chan struct{})
	q := garden.NewQueue(func(context.Context, int) error { <-release; return nil }, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	q.Serve(ctx)
	_ = q.Push(1)

	drained := make(chan error, 1)
	go func() { drained <- q.DrainAndShutdown(ctx) }()
	time.Sleep(50 * time.Millisecond) // let the drain start

	if err := q.Push(2); !errors.Is(err, garden.ErrQueueDraining) {
		t.Errorf("push err=%v, want ErrQueueDraining", err)
	}
	close(release)
	if err := <-drained; err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
}

func TestQueue_DrainAfterPop(t *testing.T) {
	q := garden.NewQueue(func(context.Context, int) error { return nil }, 1)
	_ = q.Push(1)
	if _, ok := q.Pop(); !ok {
		t.Fatal("expected an item")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	q.Serve(ctx)
	if err := q.DrainAndShutdown(ctx); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
}

func TestQueue_Stop(t *testing.T) {
	expired, cancelExpired := context.WithCancel(context.Background())
	cancelExpired()

	for _, tc := range []struct {
		name      string
		rateLimit bool
		stop      func(*testing.T, *garden.Queue[int], context.CancelFunc)
	}{
		{name: "close", stop: func(_ *testing.T, q *garden.Queue[int], _ context.CancelFunc) {
			q.Close()
		}},
		{name: "serve context cancelled", stop: func(_ *testing.T, _ *garden.Queue[int], cancel context.CancelFunc) {
			cancel()
		}},
		{name: "drain timeout", stop: func(t *testing.T, q *garden.Queue[int], _ context.CancelFunc) {
			if err := q.DrainAndShutdown(expired); !errors.Is(err, context.Canceled) {
				t.Errorf("drain err=%v", err)
			}
		}},
		{name: "cancelled while rate limited", rateLimit: true, stop: func(_ *testing.T, _ *garden.Queue[int], cancel context.CancelFunc) {
			cancel()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{}, 10)
			release := make(chan struct{})
			var runs atomic.Int64
			q := garden.NewQueue(func(context.Context, int) error {
				runs.Add(1)
				started <- struct{}{}
				<-release
				return nil
			}, 1)
			if tc.rateLimit {
				q.WithRateLimit(1, time.Hour)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			q.Serve(ctx)
			for i := range 5 {
				_ = q.Push(i)
			}
			<-started

			tc.stop(t, q, cancel)
			if err := q.Push(99); !errors.Is(err, garden.ErrQueueClosed) {
				t.Errorf("push err=%v, want ErrQueueClosed", err)
			}
			close(release)

			waitCtx, cancelWait := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancelWait()
			if err := q.Shutdown(waitCtx); err != nil {
				t.Fatalf("shutdown err: %v", err)
			}
			if runs.Load() != 1 {
				t.Errorf("runs=%d, want 1", runs.Load())
			}
		})
	}
}

func TestQueue_ShutdownDuringBackoff(t *testing.T) {
	backingOff := make(chan struct{})
	var deadLetters atomic.Int64
	q := garden.NewQueue(func(context.Context, int) error { return errors.New("boom") }, 1).
		WithRetries(1).
		WithBackoff(func(int) time.Duration {
			close(backingOff)
			return time.Hour
		}).
		OnDeadLetter(func(int, error, int) { deadLetters.Add(1) })
	q.Serve(t.Context())
	_ = q.Push(1)
	<-backingOff

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := q.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
	if deadLetters.Load() != 0 {
		t.Error("a discarded item was sent to the dead letter handler")
	}
}

func TestQueue_ShutdownWithoutServe(t *testing.T) {
	q := garden.NewQueue(func(context.Context, int) error { return nil }, 1)
	if err := q.DrainAndShutdown(t.Context()); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
}

func TestInvalidConfiguration(t *testing.T) {
	worker := func(context.Context, int) error { return nil }
	hooks := garden.PersistentHooks[int]{
		CommitPending: mockCommitPending,
		CommitSuccess: mockCommitSuccess,
	}
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: expected a panic", name)
			}
		}()
		fn()
	}

	for _, count := range []int{0, -1} {
		if _, err := garden.NewPersistentQueue(worker, count, hooks); err == nil {
			t.Errorf("count %d: expected an error", count)
		}
		mustPanic("NewQueue", func() { garden.NewQueue(worker, count) })
	}

	persistent, err := garden.NewPersistentQueue(worker, 1, hooks)
	if err != nil {
		t.Fatalf("failed to create PersistentQueue, err: %v", err)
	}
	for _, limit := range []struct {
		items    int
		interval time.Duration
	}{{0, time.Second}, {-1, time.Second}, {1, 0}, {1, -time.Second}} {
		mustPanic("Queue.WithRateLimit", func() {
			garden.NewQueue(worker, 1).WithRateLimit(limit.items, limit.interval)
		})
		mustPanic("PersistentQueue.WithRateLimit", func() {
			persistent.WithRateLimit(limit.items, limit.interval)
		})
	}
}

func TestQueue_RateLimitHasNoInitialBurst(t *testing.T) {
	var started atomic.Int64
	q := garden.NewQueue(func(context.Context, int) error {
		started.Add(1)
		return nil
	}, 8).WithRateLimit(10, time.Second)
	for i := range 40 {
		_ = q.Push(i)
	}
	q.Serve(t.Context())

	time.Sleep(950 * time.Millisecond)
	if n := started.Load(); n > 10 {
		t.Errorf("%d items started in the first second, limit is 10", n)
	}
	if err := q.Shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
}

// A drain called after the queue was closed must still wait for running items.
func TestDrainAfterCloseWaitsForRunningItems(t *testing.T) {
	type queue interface {
		Push(int) error
		Serve(context.Context)
		DrainAndShutdown(context.Context) error
	}
	for name, create := range map[string]func(func(context.Context, int) error) queue{
		"queue": func(fn func(context.Context, int) error) queue { return garden.NewQueue(fn, 1) },
		"persistent queue": func(fn func(context.Context, int) error) queue {
			q, err := garden.NewPersistentQueue(fn, 1, garden.PersistentHooks[int]{
				CommitPending: mockCommitPending,
				CommitSuccess: mockCommitSuccess,
			})
			if err != nil {
				t.Fatalf("failed to create PersistentQueue, err: %v", err)
			}
			return q
		},
	} {
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			release := make(chan struct{})
			q := create(func(context.Context, int) error {
				close(started)
				<-release
				return nil
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			q.Serve(ctx)
			_ = q.Push(1)
			<-started
			cancel()

			waitCtx, cancelWait := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancelWait()
			drained := make(chan error, 1)
			go func() { drained <- q.DrainAndShutdown(waitCtx) }()
			select {
			case err := <-drained:
				t.Fatalf("drain returned with an item running, err: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			close(release)
			if err := <-drained; !errors.Is(err, garden.ErrQueueClosed) {
				t.Errorf("drain err=%v, want ErrQueueClosed", err)
			}
		})
	}
}

// Pop blocks until there is an item, and gives up once no item can come.
func TestQueue_PopBlocks(t *testing.T) {
	for _, tc := range []struct {
		name   string
		unlock func(*garden.Queue[int])
		ok     bool
	}{
		{name: "push", unlock: func(q *garden.Queue[int]) { _ = q.Push(1) }, ok: true},
		{name: "close", unlock: func(q *garden.Queue[int]) { q.Close() }},
		{name: "drain", unlock: func(q *garden.Queue[int]) { _ = q.DrainAndShutdown(context.Background()) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := garden.NewQueue(func(context.Context, int) error { return nil }, 1)
			popped := make(chan bool, 1)
			go func() {
				_, ok := q.Pop()
				popped <- ok
			}()
			select {
			case <-popped:
				t.Fatal("Pop returned from an empty queue")
			case <-time.After(20 * time.Millisecond):
			}

			tc.unlock(q)
			select {
			case ok := <-popped:
				if ok != tc.ok {
					t.Errorf("ok=%v, want %v", ok, tc.ok)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Pop is still blocked")
			}
		})
	}
}

func TestQueue_ClosedQueueRunsNothing(t *testing.T) {
	var runs atomic.Int64
	q := garden.NewQueue(func(context.Context, int) error {
		runs.Add(1)
		return nil
	}, 2)
	_ = q.Push(1)
	q.Close()
	if _, ok := q.Pop(); ok {
		t.Error("Pop returned an item from a closed queue")
	}
	q.Serve(t.Context())
	if err := q.Shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
	if runs.Load() != 0 {
		t.Errorf("runs=%d, want 0", runs.Load())
	}
}
