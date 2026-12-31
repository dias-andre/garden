package garden_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dias-andre/garden"
)

type stoppable interface {
	Push(int) error
	Serve(context.Context)
	Shutdown(context.Context) error
	DrainAndShutdown(context.Context) error
}

// results counts how the items were reported by either kind of queue.
type results struct{ successes, failures atomic.Int64 }

var queueKinds = map[string]func(*testing.T, int, *results, func(context.Context, int) error) stoppable{
	"queue": func(_ *testing.T, workers int, r *results, fn func(context.Context, int) error) stoppable {
		// Queue has no success hook, so the worker result stands in for it
		return garden.NewQueue(func(ctx context.Context, item int) error {
			err := fn(ctx, item)
			if err == nil {
				r.successes.Add(1)
			}
			return err
		}, workers).OnDeadLetter(func(int, error, int) { r.failures.Add(1) })
	},
	"persistent queue": func(t *testing.T, workers int, r *results, fn func(context.Context, int) error) stoppable {
		t.Helper()
		q, err := garden.NewPersistentQueue(fn, workers, garden.PersistentHooks[int]{
			CommitPending: mockCommitPending,
			CommitSuccess: func(context.Context, int) error {
				r.successes.Add(1)
				return nil
			},
			CommitFailed: func(context.Context, int, error, int) error {
				r.failures.Add(1)
				return nil
			},
		})
		if err != nil {
			t.Fatalf("failed to create PersistentQueue, err: %v", err)
		}
		return q
	},
}

// Stopping must let a running item finish while the deadline has not expired.
func TestWorkerContext_GracefulStop(t *testing.T) {
	type stop func(stoppable, context.CancelFunc, context.Context) error
	stops := map[string]stop{
		"shutdown": func(q stoppable, _ context.CancelFunc, ctx context.Context) error {
			return q.Shutdown(ctx)
		},
		"drain": func(q stoppable, _ context.CancelFunc, ctx context.Context) error {
			return q.DrainAndShutdown(ctx)
		},
		"serve context cancelled": func(q stoppable, cancel context.CancelFunc, ctx context.Context) error {
			cancel()
			return q.Shutdown(ctx)
		},
	}

	for kind, create := range queueKinds {
		for name, stop := range stops {
			t.Run(kind+"/"+name, func(t *testing.T) {
				var r results
				started := make(chan struct{})
				release := make(chan struct{})
				var workerErr error
				q := create(t, 1, &r, func(ctx context.Context, _ int) error {
					close(started)
					<-release
					workerErr = ctx.Err()
					return nil
				})
				serveCtx, cancel := context.WithCancel(t.Context())
				defer cancel()
				q.Serve(serveCtx)
				if err := q.Push(1); err != nil {
					t.Fatalf("push err: %v", err)
				}
				<-started

				waitCtx, cancelWait := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancelWait()
				stopped := make(chan error, 1)
				go func() { stopped <- stop(q, cancel, waitCtx) }()
				time.Sleep(50 * time.Millisecond) // let the stop begin
				close(release)

				if err := <-stopped; err != nil {
					t.Fatalf("stop err: %v", err)
				}
				if workerErr != nil {
					t.Errorf("worker context err=%v, want nil", workerErr)
				}
				if r.successes.Load() != 1 || r.failures.Load() != 0 {
					t.Errorf("successes=%d failures=%d, want 1 and 0", r.successes.Load(), r.failures.Load())
				}
			})
		}
	}
}

// An expired deadline interrupts the running item, which neither succeeds nor fails.
func TestWorkerContext_CancelledOnDeadline(t *testing.T) {
	stops := map[string]func(stoppable, context.Context) error{
		"shutdown": stoppable.Shutdown,
		"drain":    stoppable.DrainAndShutdown,
	}

	for kind, create := range queueKinds {
		for name, stop := range stops {
			t.Run(kind+"/"+name, func(t *testing.T) {
				var r results
				started := make(chan struct{})
				interrupted := make(chan struct{})
				q := create(t, 1, &r, func(ctx context.Context, _ int) error {
					close(started)
					<-ctx.Done()
					close(interrupted)
					return ctx.Err()
				})
				q.Serve(t.Context())
				if err := q.Push(1); err != nil {
					t.Fatalf("push err: %v", err)
				}
				<-started

				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancel()
				if err := stop(q, ctx); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("stop err=%v, want DeadlineExceeded", err)
				}
				select {
				case <-interrupted:
				case <-time.After(2 * time.Second):
					t.Fatal("worker context was not cancelled")
				}

				// wait for the worker to return before checking the results
				if err := q.Shutdown(t.Context()); err != nil {
					t.Fatalf("shutdown err: %v", err)
				}
				if r.successes.Load() != 0 || r.failures.Load() != 0 {
					t.Errorf("successes=%d failures=%d, want 0 and 0", r.successes.Load(), r.failures.Load())
				}
			})
		}
	}
}

// Workers freed by the cancellation must not pick up more items.
func TestWorkerContext_NothingStartsAfterDeadline(t *testing.T) {
	for kind, create := range queueKinds {
		t.Run(kind, func(t *testing.T) {
			var late atomic.Int64
			for range 100 {
				var r results
				started := make(chan struct{}, 100)
				q := create(t, 4, &r, func(ctx context.Context, _ int) error {
					if ctx.Err() != nil {
						late.Add(1)
						return ctx.Err()
					}
					started <- struct{}{}
					<-ctx.Done()
					return ctx.Err()
				})
				for i := range 50 {
					if err := q.Push(i); err != nil {
						t.Fatalf("push err: %v", err)
					}
				}
				q.Serve(t.Context())
				<-started

				ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
				_ = q.DrainAndShutdown(ctx)
				cancel()
				if err := q.Shutdown(t.Context()); err != nil {
					t.Fatalf("shutdown err: %v", err)
				}
			}
			if n := late.Load(); n != 0 {
				t.Errorf("%d items started with a cancelled context", n)
			}
		})
	}
}

func TestWorkerContext_KeepsServeValues(t *testing.T) {
	type key struct{}
	for kind, create := range queueKinds {
		t.Run(kind, func(t *testing.T) {
			var r results
			var got any
			q := create(t, 1, &r, func(ctx context.Context, _ int) error {
				got = ctx.Value(key{})
				return nil
			})
			q.Serve(context.WithValue(t.Context(), key{}, "value"))
			if err := q.Push(1); err != nil {
				t.Fatalf("push err: %v", err)
			}
			if err := q.DrainAndShutdown(t.Context()); err != nil {
				t.Fatalf("shutdown err: %v", err)
			}
			if got != "value" {
				t.Errorf("value=%v, want %q", got, "value")
			}
		})
	}
}

// Without Serve there is no worker context to cancel.
func TestWorkerContext_ExpiredStopWithoutServe(t *testing.T) {
	expired, cancel := context.WithCancel(context.Background())
	cancel()

	for kind, create := range queueKinds {
		t.Run(kind, func(t *testing.T) {
			// repeated because select picks a random case when both are ready
			for range 200 {
				var r results
				noop := func(context.Context, int) error { return nil }
				_ = create(t, 1, &r, noop).Shutdown(expired)
				_ = create(t, 1, &r, noop).DrainAndShutdown(expired)
			}
		})
	}
}
