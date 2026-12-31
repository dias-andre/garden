package garden

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dias-andre/garden/internal/lib"
)

type queueJob[T any] struct {
	item      T
	attempts  int
	lastErr   error
	lastRetry time.Time
}

// localSource is the in-memory buffer of a queue and the keeper of its state.
// It implements scheds.SchedulerSourceWithRetry.
type localSource[T any] struct {
	mu   sync.Mutex
	cond *sync.Cond
	fifo *lib.Fifo[queueJob[T]]

	maxRetries int
	// accepted items that have not succeeded or failed yet
	pending atomic.Int64

	closed   bool
	draining bool

	// set by start
	ctx    context.Context
	cancel context.CancelFunc
}

func newLocalSource[T any]() *localSource[T] {
	s := &localSource[T]{fifo: lib.NewFifo[queueJob[T]]()}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// start derives the context of a run. Cancelling it closes the source.
func (s *localSource[T]) start(parent context.Context) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithCancel(parent)
	s.ctx, s.cancel = ctx, cancel
	context.AfterFunc(ctx, s.close)
	return ctx
}

// stopped must be called with mu held.
func (s *localSource[T]) stopped() bool {
	return s.closed || (s.ctx != nil && s.ctx.Err() != nil)
}

func (s *localSource[T]) hookContext() context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx == nil {
		return context.Background()
	}
	return context.WithoutCancel(s.ctx)
}

// abandoned reports whether the source was stopped before all items finished.
func (s *localSource[T]) abandoned() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopped() && s.pending.Load() > 0
}

// accepting must be called with mu held. It returns why new items are refused.
func (s *localSource[T]) accepting() error {
	if s.stopped() {
		return ErrQueueClosed
	}
	if s.draining {
		return ErrQueueDraining
	}
	return nil
}

// reserve counts a new item as pending before it is queued, so a drain cannot
// finish while the item is still being committed.
func (s *localSource[T]) reserve() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.accepting(); err != nil {
		return err
	}
	s.pending.Add(1)
	return nil
}

// add queues new jobs. It accepts all or none.
func (s *localSource[T]) add(jobs ...queueJob[T]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.accepting(); err != nil {
		return err
	}
	for _, job := range jobs {
		s.fifo.Push(job)
	}
	s.pending.Add(int64(len(jobs)))
	if len(jobs) == 1 {
		s.cond.Signal()
	} else {
		s.cond.Broadcast()
	}
	return nil
}

// Done releases a pending item. It only takes the lock for the last one, as the
// end of a drain is all that a waiter can learn from it.
func (s *localSource[T]) Done(queueJob[T]) {
	if s.pending.Add(-1) > 0 {
		return
	}
	// locked, so a waiter cannot miss this between its check and its Wait
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cond.Broadcast()
}

// pushJob queues a job which is already counted as pending: a reserved item or a
// retry. Both are accepted during a drain.
func (s *localSource[T]) pushJob(job queueJob[T]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrQueueClosed
	}
	s.fifo.Push(job)
	s.cond.Signal()
	return nil
}

func (s *localSource[T]) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	// cancelled under the lock, so whoever sees the source closed also sees it
	if s.cancel != nil {
		s.cancel()
	}
	s.cond.Broadcast()
}

func (s *localSource[T]) enableDraining() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped() {
		return ErrQueueClosed
	}
	s.draining = true
	s.cond.Broadcast()
	return nil
}

// Next blocks until there is a job for the scheduler. During a drain it keeps
// waiting while items are pending, as they may still be retried.
func (s *localSource[T]) Next(_ context.Context) (queueJob[T], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for s.fifo.Size() == 0 && !s.stopped() && !(s.draining && s.pending.Load() == 0) {
		s.cond.Wait()
	}

	if s.stopped() || s.fifo.Size() == 0 {
		var zero queueJob[T]
		return zero, false
	}

	return s.fifo.Pop()
}

// take removes a job on behalf of the caller, which becomes responsible for it,
// so it is no longer pending. Unlike Next, it gives up as soon as a drain finds
// the buffer empty.
func (s *localSource[T]) take() (queueJob[T], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for s.fifo.Size() == 0 && !s.stopped() && !s.draining {
		s.cond.Wait()
	}

	if s.stopped() || s.fifo.Size() == 0 {
		var zero queueJob[T]
		return zero, false
	}

	if s.pending.Add(-1) == 0 {
		s.cond.Broadcast()
	}
	return s.fifo.Pop()
}

func (s *localSource[T]) CanRetry(job queueJob[T], err error) bool {
	var permanent *permanentError
	return !errors.As(err, &permanent) && job.attempts < s.maxRetries
}

func (s *localSource[T]) EnqueueRetry(_ context.Context, job queueJob[T], err error) error {
	job.attempts++
	job.lastErr = err
	job.lastRetry = time.Now()
	return s.pushJob(job)
}
