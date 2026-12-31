package garden_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dias-andre/garden"
)

func mockCommitPending(_ context.Context, _ int) error { return nil }
func mockCommitSuccess(_ context.Context, _ int) error { return nil }

func TestPersistentQueue_PushRejected(t *testing.T) {
	var commits int
	sq, err := garden.NewPersistentQueue(func(context.Context, int) error { return nil }, 1, garden.PersistentHooks[int]{
		CommitPending: func(context.Context, int) error {
			commits++
			return nil
		},
		CommitSuccess: mockCommitSuccess,
	})
	if err != nil {
		t.Fatalf("failed to create PersistentQueue, err: %v", err)
	}

	if err := sq.Shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
	if err := sq.Push(1); !errors.Is(err, garden.ErrQueueClosed) {
		t.Errorf("push err=%v, want ErrQueueClosed", err)
	}
	if commits != 0 {
		t.Errorf("CommitPending called %d times for a rejected item", commits)
	}
}

func TestPersistentQueue_DrainWaitsForPush(t *testing.T) {
	committing := make(chan struct{})
	release := make(chan struct{})
	var processed atomic.Int64
	sq, err := garden.NewPersistentQueue(func(context.Context, int) error {
		processed.Add(1)
		return nil
	}, 1, garden.PersistentHooks[int]{
		CommitPending: func(context.Context, int) error {
			close(committing)
			<-release
			return nil
		},
		CommitSuccess: mockCommitSuccess,
	})
	if err != nil {
		t.Fatalf("failed to create PersistentQueue, err: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	sq.Serve(ctx)

	pushed := make(chan error, 1)
	go func() { pushed <- sq.Push(1) }()
	<-committing

	drained := make(chan error, 1)
	go func() { drained <- sq.DrainAndShutdown(ctx) }()
	select {
	case err := <-drained:
		t.Fatalf("drain finished before the push, err: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)

	if err := <-pushed; err != nil {
		t.Errorf("push err: %v", err)
	}
	if err := <-drained; err != nil {
		t.Errorf("shutdown err: %v", err)
	}
	if processed.Load() != 1 {
		t.Errorf("processed=%d, want 1", processed.Load())
	}
}

func TestPersistentQueue_Processing(t *testing.T) {
	numWorkers := 8
	numItems := 10_000
	var processed atomic.Int64
	sq, err := garden.NewPersistentQueue(func(_ context.Context, i int) error {
		processed.Add(1)
		return nil
	}, numWorkers, garden.PersistentHooks[int]{
		CommitPending: mockCommitPending,
		CommitSuccess: mockCommitSuccess,
	})

	if err != nil {
		t.Fatalf("failed to create PersistentQueue, err: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	sq.Serve(ctx)
	for i := range numItems {
		_ = sq.Push(i)
	}

	if err := sq.DrainAndShutdown(ctx); err != nil {
		t.Errorf("shutdown err: %v", err)
	}

	if processed.Load() != 10_000 {
		t.Fatalf("only %d of %d item were processed", processed.Load(), numItems)
	}
}

func TestPersistentQueue_Failure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		retries  int
		backoffs []int
	}{
		{name: "without retries", retries: 0},
		{name: "with retries", retries: 2, backoffs: []int{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var runs, successes, failures, retries int
			var failure error
			var backoffs []int

			sq, err := garden.NewPersistentQueue(func(context.Context, int) error {
				runs++
				return fmt.Errorf("run %d", runs)
			}, 1, garden.PersistentHooks[int]{
				CommitPending: mockCommitPending,
				CommitSuccess: func(context.Context, int) error {
					successes++
					return nil
				},
				CommitFailed: func(_ context.Context, _ int, err error, n int) error {
					failures++
					failure, retries = err, n
					return nil
				},
			})
			if err != nil {
				t.Fatalf("failed to create PersistentQueue, err: %v", err)
			}
			sq.WithRetries(tc.retries).WithBackoff(func(n int) time.Duration {
				backoffs = append(backoffs, n)
				return time.Millisecond
			})

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			sq.Serve(ctx)
			if err := sq.Push(1); err != nil {
				t.Fatalf("push err: %v", err)
			}
			if err := sq.DrainAndShutdown(ctx); err != nil {
				t.Fatalf("shutdown err: %v", err)
			}

			total := tc.retries + 1
			if successes != 0 || failures != 1 {
				t.Errorf("successes=%d failures=%d, want 0 and 1", successes, failures)
			}
			if retries != tc.retries {
				t.Errorf("retries=%d, want %d", retries, tc.retries)
			}
			if want := fmt.Sprintf("run %d", total); failure == nil || failure.Error() != want {
				t.Errorf("err=%v, want %q", failure, want)
			}
			if !slices.Equal(backoffs, tc.backoffs) {
				t.Errorf("backoffs=%v, want %v", backoffs, tc.backoffs)
			}
		})
	}
}

func TestPersistentQueue_Stop(t *testing.T) {
	expired, cancelExpired := context.WithCancel(context.Background())
	cancelExpired()

	for _, tc := range []struct {
		name      string
		rateLimit bool
		stop      func(*testing.T, *garden.PersistentQueue[int], context.CancelFunc)
	}{
		{name: "shutdown", stop: func(t *testing.T, sq *garden.PersistentQueue[int], _ context.CancelFunc) {
			if err := sq.Shutdown(expired); !errors.Is(err, context.Canceled) {
				t.Errorf("shutdown err=%v", err)
			}
		}},
		{name: "serve context cancelled", stop: func(_ *testing.T, _ *garden.PersistentQueue[int], cancel context.CancelFunc) {
			cancel()
		}},
		{name: "drain timeout", stop: func(t *testing.T, sq *garden.PersistentQueue[int], _ context.CancelFunc) {
			if err := sq.DrainAndShutdown(expired); !errors.Is(err, context.Canceled) {
				t.Errorf("drain err=%v", err)
			}
		}},
		{name: "cancelled while rate limited", rateLimit: true, stop: func(_ *testing.T, _ *garden.PersistentQueue[int], cancel context.CancelFunc) {
			cancel()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{}, 10)
			release := make(chan struct{})
			var runs, successes, failures atomic.Int64
			sq, err := garden.NewPersistentQueue(func(context.Context, int) error {
				runs.Add(1)
				started <- struct{}{}
				<-release
				return nil
			}, 1, garden.PersistentHooks[int]{
				CommitPending: mockCommitPending,
				CommitSuccess: func(context.Context, int) error {
					successes.Add(1)
					return nil
				},
				CommitFailed: func(context.Context, int, error, int) error {
					failures.Add(1)
					return nil
				},
			})
			if err != nil {
				t.Fatalf("failed to create PersistentQueue, err: %v", err)
			}
			if tc.rateLimit {
				sq.WithRateLimit(1, time.Hour)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sq.Serve(ctx)
			for i := range 5 {
				if err := sq.Push(i); err != nil {
					t.Fatalf("push err: %v", err)
				}
			}
			<-started

			tc.stop(t, sq, cancel)
			if err := sq.Push(99); !errors.Is(err, garden.ErrQueueClosed) {
				t.Errorf("push err=%v, want ErrQueueClosed", err)
			}
			close(release)

			waitCtx, cancelWait := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancelWait()
			if err := sq.Shutdown(waitCtx); err != nil {
				t.Fatalf("shutdown err: %v", err)
			}
			if runs.Load() != 1 || successes.Load() != 1 || failures.Load() != 0 {
				t.Errorf("runs=%d successes=%d failures=%d, want 1, 1 and 0",
					runs.Load(), successes.Load(), failures.Load())
			}
		})
	}
}

func TestPersistentQueue_ShutdownInterruptsBackoff(t *testing.T) {
	backingOff := make(chan struct{})
	var failures atomic.Int64
	sq, err := garden.NewPersistentQueue(func(context.Context, int) error {
		return errors.New("boom")
	}, 1, garden.PersistentHooks[int]{
		CommitPending: mockCommitPending,
		CommitSuccess: mockCommitSuccess,
		CommitFailed: func(context.Context, int, error, int) error {
			failures.Add(1)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("failed to create PersistentQueue, err: %v", err)
	}
	sq.WithRetries(1).WithBackoff(func(int) time.Duration {
		close(backingOff)
		return time.Hour
	})
	sq.Serve(t.Context())
	if err := sq.Push(1); err != nil {
		t.Fatalf("push err: %v", err)
	}
	<-backingOff

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := sq.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
	if failures.Load() != 0 {
		t.Errorf("an interrupted item was reported as failed")
	}
}

func TestPersistentQueue_HookErrors(t *testing.T) {
	boom := errors.New("store down")

	for _, tc := range []struct {
		name      string
		workerErr error
	}{
		{name: "commit success"},
		{name: "commit failed", workerErr: errors.New("job")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			release := make(chan struct{})
			var reported, commitCtxErr error
			commit := func(ctx context.Context) error {
				commitCtxErr = ctx.Err()
				return boom
			}
			sq, err := garden.NewPersistentQueue(func(context.Context, int) error {
				close(started)
				<-release
				return tc.workerErr
			}, 1, garden.PersistentHooks[int]{
				CommitPending: mockCommitPending,
				CommitSuccess: func(ctx context.Context, _ int) error { return commit(ctx) },
				CommitFailed:  func(ctx context.Context, _ int, _ error, _ int) error { return commit(ctx) },
				OnHookError:   func(_ context.Context, _ int, err error) { reported = err },
			})
			if err != nil {
				t.Fatalf("failed to create PersistentQueue, err: %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sq.Serve(ctx)
			if err := sq.Push(1); err != nil {
				t.Fatalf("push err: %v", err)
			}
			<-started
			cancel()
			close(release)

			waitCtx, cancelWait := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancelWait()
			if err := sq.Shutdown(waitCtx); err != nil {
				t.Fatalf("shutdown err: %v", err)
			}
			if commitCtxErr != nil {
				t.Errorf("hook context was cancelled: %v", commitCtxErr)
			}
			if !errors.Is(reported, boom) {
				t.Errorf("reported=%v, want it to wrap %v", reported, boom)
			}
		})
	}
}

func TestPersistentQueue_Restore(t *testing.T) {
	var commits, successes atomic.Int64
	var processed []int
	sq, err := garden.NewPersistentQueue(func(_ context.Context, i int) error {
		processed = append(processed, i)
		return nil
	}, 1, garden.PersistentHooks[int]{
		CommitPending: func(context.Context, int) error {
			commits.Add(1)
			return nil
		},
		CommitSuccess: func(context.Context, int) error {
			successes.Add(1)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("failed to create PersistentQueue, err: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	// before and after Serve
	if err := sq.Restore(1, 2); err != nil {
		t.Fatalf("restore err: %v", err)
	}
	sq.Serve(ctx)
	if err := sq.Restore(3); err != nil {
		t.Fatalf("restore err: %v", err)
	}
	if err := sq.DrainAndShutdown(ctx); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}

	if !slices.Equal(processed, []int{1, 2, 3}) {
		t.Errorf("processed=%v, want [1 2 3]", processed)
	}
	if commits.Load() != 0 || successes.Load() != 3 {
		t.Errorf("pending commits=%d successes=%d, want 0 and 3", commits.Load(), successes.Load())
	}
	if err := sq.Restore(4); !errors.Is(err, garden.ErrQueueClosed) {
		t.Errorf("restore err=%v, want ErrQueueClosed", err)
	}
}

// Without CommitPending the queue is fed only by Restore.
func TestPersistentQueue_WithoutCommitPending(t *testing.T) {
	var processed atomic.Int64
	sq, err := garden.NewPersistentQueue(func(context.Context, int) error {
		processed.Add(1)
		return nil
	}, 1, garden.PersistentHooks[int]{CommitSuccess: mockCommitSuccess})
	if err != nil {
		t.Fatalf("failed to create PersistentQueue, err: %v", err)
	}
	sq.Serve(t.Context())

	if err := sq.Push(1); err == nil {
		t.Error("expected Push to fail without CommitPending")
	}
	if err := sq.Restore(2); err != nil {
		t.Fatalf("restore err: %v", err)
	}
	if err := sq.DrainAndShutdown(t.Context()); err != nil {
		t.Fatalf("shutdown err: %v", err)
	}
	if processed.Load() != 1 {
		t.Errorf("processed=%d, want only the restored item", processed.Load())
	}
}
