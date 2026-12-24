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

func TestSourcedQueue_PushRejected(t *testing.T) {
	var commits int
	sq, err := garden.NewSourcedQueue(func(int) error { return nil }, 1, garden.SourcedHooks[int]{
		CommitPending: func(context.Context, int) error {
			commits++
			return nil
		},
		CommitSuccess: mockCommitSuccess,
	})
	if err != nil {
		t.Fatalf("failed to create SourcedQueue, err: %v", err)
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

func TestSourcedQueue_DrainWaitsForPush(t *testing.T) {
	committing := make(chan struct{})
	release := make(chan struct{})
	var processed atomic.Int64
	sq, err := garden.NewSourcedQueue(func(int) error {
		processed.Add(1)
		return nil
	}, 1, garden.SourcedHooks[int]{
		CommitPending: func(context.Context, int) error {
			close(committing)
			<-release
			return nil
		},
		CommitSuccess: mockCommitSuccess,
	})
	if err != nil {
		t.Fatalf("failed to create SourcedQueue, err: %v", err)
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

func TestSourcedQueue_Processing(t *testing.T) {
	numWorkers := 8
	numItems := 10_000
	var processed atomic.Int64
	sq, err := garden.NewSourcedQueue(func(i int) error {
		processed.Add(1)
		return nil
	}, numWorkers, garden.SourcedHooks[int]{
		CommitPending: mockCommitPending,
		CommitSuccess: mockCommitSuccess,
	})

	if err != nil {
		t.Fatalf("failed to create SourcedQueue, err: %v", err)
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

func TestSourcedQueue_Failure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		retries  int
		backoffs []int
	}{
		{name: "without retries", retries: 0},
		{name: "with retries", retries: 2, backoffs: []int{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var runs, successes, failures, attempts int
			var failure error
			var backoffs []int

			sq, err := garden.NewSourcedQueue(func(int) error {
				runs++
				return fmt.Errorf("run %d", runs)
			}, 1, garden.SourcedHooks[int]{
				CommitPending: mockCommitPending,
				CommitSuccess: func(context.Context, int) error {
					successes++
					return nil
				},
				CommitFailed: func(_ context.Context, _ int, err error, n int) error {
					failures++
					failure, attempts = err, n
					return nil
				},
			})
			if err != nil {
				t.Fatalf("failed to create SourcedQueue, err: %v", err)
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
			if attempts != total {
				t.Errorf("attempts=%d, want %d", attempts, total)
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
