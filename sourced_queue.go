package garden

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/dias-andre/garden/internal/lib"
	"github.com/dias-andre/garden/internal/scheds"
)

// implements scheds.SchedulerSourceWithRetry
type localSource[T any] struct {
	mu   sync.Mutex
	cond *sync.Cond
	fifo *lib.Fifo[queueJob[T]]

	maxRetries int
	// accepted items that have not succeeded or failed yet
	pending int

	closed   bool
	draining bool
}

// reserve counts a new item as pending before it is committed, so a drain
// cannot finish while the CommitPending hook is still running.
func (s *localSource[T]) reserve() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrQueueClosed
	}
	if s.draining {
		return ErrQueueDraining
	}
	s.pending++
	return nil
}

// Done releases a pending item.
func (s *localSource[T]) Done(queueJob[T]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending--
	s.cond.Broadcast()
}

func (s *localSource[T]) pushJob(job queueJob[T]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrQueueClosed
	}
	s.fifo.Push(job)
	s.cond.Broadcast()
	return nil
}

func (s *localSource[T]) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.cond.Broadcast()
}

func (s *localSource[T]) enableDraining() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrQueueClosed
	}
	s.draining = true
	s.cond.Broadcast()
	s.mu.Unlock()
	return nil
}

func (s *localSource[T]) Next(_ context.Context) (queueJob[T], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for s.fifo.Size() == 0 && !s.closed && !(s.draining && s.pending == 0) {
		s.cond.Wait()
	}

	if s.fifo.Size() == 0 {
		var zero queueJob[T]
		return zero, false
	}

	return s.fifo.Pop()
}

func (s *localSource[T]) CanRetry(job queueJob[T], _ error) bool {
	if s.maxRetries > 0 && job.attempts < s.maxRetries {
		return true
	}
	return false
}

func (s *localSource[T]) EnqueueRetry(_ context.Context, job queueJob[T], err error) error {
	job.attempts++
	job.lastErr = err
	job.lastRetry = time.Now()
	return s.pushJob(job)
}

type SourcedHooks[T any] struct {
	CommitPending func(ctx context.Context, item T) error
	CommitSuccess func(ctx context.Context, item T) error

	CommitFailed func(ctx context.Context, item T, err error, attempts int) error
}

type SourcedQueue[T any] struct {
	workerFn  func(T) error
	source    *localSource[T]
	scheduler *scheds.Scheduler[queueJob[T]]

	hooks SourcedHooks[T]

	ctx       context.Context
	cancelCtx context.CancelFunc
}

func NewSourcedQueue[T any](fn func(T) error, count int, h SourcedHooks[T]) (*SourcedQueue[T], error) {
	if h.CommitPending == nil {
		return nil, errors.New("CommitPending is required")
	}
	if h.CommitSuccess == nil {
		return nil, errors.New("CommitSuccess is required")
	}

	fifo := lib.NewFifo[queueJob[T]]()
	sq := &SourcedQueue[T]{
		workerFn: fn,
		source: &localSource[T]{
			fifo: fifo,
		},
		scheduler: &scheds.Scheduler[queueJob[T]]{
			WorkerFn: func(job queueJob[T]) error {
				return fn(job.item)
			},
			WorkerCount: count,
		},
	}
	sq.source.cond = sync.NewCond(&sq.source.mu)
	sq.scheduler.Source = sq.source
	sq.hooks = h

	sq.scheduler.OnSuccessHook = func(ctx context.Context, qj queueJob[T]) {
		sq.hooks.CommitSuccess(ctx, qj.item)
	}

	if sq.hooks.CommitFailed != nil {
		sq.scheduler.OnFailureHook = func(ctx context.Context, qj queueJob[T], err error) {
			sq.hooks.CommitFailed(ctx, qj.item, err, qj.attempts+1)
		}
	}

	sq.ctx, sq.cancelCtx = context.WithCancel(context.Background())

	return sq, nil
}

// Push commits the item as pending and queues it for processing.
//
// CommitPending is not called if the queue is already closed or draining.
func (sq *SourcedQueue[T]) Push(item T) error {
	if err := sq.source.reserve(); err != nil {
		return err
	}
	job := queueJob[T]{item: item}
	if err := sq.hooks.CommitPending(sq.ctx, item); err != nil {
		sq.source.Done(job)
		return err
	}
	// The queue may have been closed meanwhile. The item is already committed,
	// so it stays pending in the store.
	if err := sq.source.pushJob(job); err != nil {
		sq.source.Done(job)
	}
	return nil
}

func (sq *SourcedQueue[T]) Serve(ctx context.Context) {
	sq.ctx, sq.cancelCtx = context.WithCancel(ctx)
	sq.scheduler.Start(ctx)
}

func (sq *SourcedQueue[T]) Shutdown(ctx context.Context) error {
	sq.source.close()
	done := make(chan struct{})
	go func() {
		sq.scheduler.WaitRoutines()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (sq *SourcedQueue[T]) DrainAndShutdown(ctx context.Context) error {
	if drainErr := sq.source.enableDraining(); drainErr != nil {
		return drainErr
	}
	done := make(chan struct{})
	go func() {
		sq.scheduler.WaitRoutines()
		sq.cancelCtx()
		done <- struct{}{}
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		sq.source.close()
		return ctx.Err()
	}
}

func (sq *SourcedQueue[T]) WithRetries(r int) *SourcedQueue[T] {
	sq.source.maxRetries = r
	return sq
}

func (sq *SourcedQueue[T]) WithRateLimit(items int, interval time.Duration) *SourcedQueue[T] {
	sq.scheduler.WithRateLimit(items, interval)
	return sq
}

func (sq *SourcedQueue[T]) WithBackoff(b func(int) time.Duration) *SourcedQueue[T] {
	sq.scheduler.OnBackoffHook = func(qj queueJob[T], ctx context.Context) {
		// attempts is incremented only when the job is re-enqueued
		backoff := b(qj.attempts + 1)
		if backoff > 0 {
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
		}
	}
	return sq
}
