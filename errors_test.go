package garden_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/dias-andre/garden"
)

func TestPermanent(t *testing.T) {
	cause := errors.New("mailbox does not exist")

	if err := garden.Permanent(nil); err != nil {
		t.Errorf("Permanent(nil)=%v, want nil", err)
	}

	for _, tc := range []struct {
		name string
		err  error
		runs int64
	}{
		{name: "permanent", err: garden.Permanent(cause), runs: 1},
		{name: "wrapped permanent", err: fmt.Errorf("send: %w", garden.Permanent(cause)), runs: 1},
		{name: "ordinary", err: cause, runs: 3},
	} {
		for _, kind := range []string{"queue", "persistent queue"} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				var runs atomic.Int64
				var got error
				var retries int
				fn := func(context.Context, int) error {
					runs.Add(1)
					return tc.err
				}
				failed := func(err error, n int) { got, retries = err, n }

				var q stoppable
				if kind == "queue" {
					q = garden.NewQueue(fn, 1).WithRetries(2).
						OnDeadLetter(func(_ int, err error, n int) { failed(err, n) })
				} else {
					p, err := garden.NewPersistentQueue(fn, 1, garden.PersistentHooks[int]{
						CommitPending: mockCommitPending,
						CommitSuccess: mockCommitSuccess,
						CommitFailed: func(_ context.Context, _ int, err error, n int) error {
							failed(err, n)
							return nil
						},
					})
					if err != nil {
						t.Fatalf("failed to create PersistentQueue, err: %v", err)
					}
					q = p.WithRetries(2)
				}

				q.Serve(t.Context())
				if err := q.Push(1); err != nil {
					t.Fatalf("push err: %v", err)
				}
				if err := q.DrainAndShutdown(t.Context()); err != nil {
					t.Fatalf("shutdown err: %v", err)
				}

				if runs.Load() != tc.runs || retries != int(tc.runs-1) {
					t.Errorf("runs=%d retries=%d, want %d and %d", runs.Load(), retries, tc.runs, tc.runs-1)
				}
				if !errors.Is(got, cause) {
					t.Errorf("handler got %v, want it to wrap %v", got, cause)
				}
			})
		}
	}
}
