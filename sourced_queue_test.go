package garden_test

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dias-andre/garden"
)

func mockCommitPending(_ context.Context, _ int) error { return nil }
func mockCommitSuccess(_ context.Context, _ int) error { return nil }

func TestSourcedQueue_PushPop(t *testing.T) {
	sq, err := garden.NewSourcedQueue(func(i int) error {
		return nil
	}, 2, garden.SourcedHooks[int]{
		CommitPending: mockCommitPending,
		CommitSuccess: mockCommitSuccess,
	})

	if err != nil {
		t.Fatalf("failed to create SourcedQueue, err: %v", err)
	}

	_ = sq.Push(1)
	_ = sq.Push(2)
	_ = sq.Push(3)

	got, ok := sq.Pop(t.Context())
	if !ok || got != 1 {
		t.Fatalf("expected (1, true), got (%d, %v)", got, ok)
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
