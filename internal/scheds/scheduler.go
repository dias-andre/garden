// Package scheds provides scheduler definitions
package scheds

import (
	"cmp"
	"context"
	"sync"
	"time"

	"github.com/dias-andre/garden/internal/lib"
)

type SchedulerSource[T any] interface {
	// Next blocks until there is a job. It returns false when no more jobs will come.
	Next(context.Context) (T, bool)
	// Done is called once a job has succeeded or definitively failed.
	Done(T)
}

type SchedulerSourceWithRetry[T any] interface {
	SchedulerSource[T]
	CanRetry(T, error) bool
	EnqueueRetry(ctx context.Context, j T, e error) error
}

type Scheduler[T any] struct {
	WorkerCount int
	// Buffer is how many jobs may wait between the source and the workers. Zero
	// means one per worker.
	Buffer   int
	Source   SchedulerSource[T]
	WorkerFn func(context.Context, T) error

	UseRateLimit bool
	Limiter      *lib.RateLimiter

	OnFailureHook func(context.Context, T, error)
	OnSuccessHook func(context.Context, T)
	OnBackoffHook func(T, context.Context)

	wg         sync.WaitGroup
	ctx        context.Context
	workCtx    context.Context
	workCancel context.CancelFunc

	dispatchedJobs chan T
}

func (s *Scheduler[T]) onSuccess(j T) {
	if s.OnSuccessHook != nil {
		s.OnSuccessHook(s.ctx, j)
	}
	s.Source.Done(j)
}

func (s *Scheduler[T]) onFailure(j T, err error) {
	if s.OnFailureHook != nil {
		s.OnFailureHook(s.ctx, j, err)
	}
	s.Source.Done(j)
}

func (s *Scheduler[T]) handleBackoff(job T) {
	if s.OnBackoffHook != nil {
		s.OnBackoffHook(job, s.ctx)
	}
}

func (s *Scheduler[T]) processJob(job T) {
	err := s.WorkerFn(s.workCtx, job)

	// interrupted by CancelWork: the job neither succeeded nor failed
	if err != nil && s.workCtx.Err() != nil {
		return
	}

	if err != nil {
		source, ok := s.Source.(SchedulerSourceWithRetry[T])
		// supports retry
		if ok && source.CanRetry(job, err) {
			s.handleBackoff(job)
			// Once stopped, the job is abandoned: it neither succeeded nor failed.
			if s.ctx.Err() != nil {
				return
			}
			if retryErr := source.EnqueueRetry(s.ctx, job, err); retryErr != nil && s.ctx.Err() == nil {
				s.onFailure(job, retryErr)
			}
			return
		}
		s.onFailure(job, err)
		return
	}
	s.onSuccess(job)
}

func (s *Scheduler[T]) WithRateLimit(items int, t time.Duration) *Scheduler[T] {
	s.UseRateLimit = true
	s.Limiter = lib.NewRateLimiter(items, t)
	return s
}

func (s *Scheduler[T]) WaitRoutines() {
	s.wg.Wait()
}

// Start runs the dispatcher and the workers. Cancelling ctx stops them: running
// jobs finish, and no other job is started. The context given to WorkerFn keeps
// the values of ctx and is cancelled only by CancelWork. The Source must also
// make Next return false once ctx is cancelled.
func (s *Scheduler[T]) Start(ctx context.Context) {
	s.workCtx, s.workCancel = context.WithCancel(context.WithoutCancel(ctx))
	s.ctx = ctx
	s.dispatchedJobs = make(chan T, cmp.Or(s.Buffer, s.WorkerCount))
	s.wg.Go(func() {
		defer close(s.dispatchedJobs)
		for {
			item, ok := s.Source.Next(ctx)
			if !ok {
				return
			}
			select {
			case s.dispatchedJobs <- item:
			case <-s.ctx.Done():
				return
			}
		}
	})

	for i := 0; i < s.WorkerCount; i++ {
		s.wg.Add(1)
		go func(id int, items <-chan T) {
			defer s.wg.Done()
			for item := range items {
				if s.UseRateLimit && ctx.Err() == nil {
					// an error means ctx was cancelled, which is checked below
					_ = s.Limiter.Wait(ctx)
				}
				if ctx.Err() != nil {
					continue
				}
				s.processJob(item)
			}
		}(i, s.dispatchedJobs)
	}
}

// CancelWork cancels the context of the running jobs. It does not stop the
// scheduler, so cancel the context given to Start first. It does nothing if
// Start was not called.
func (s *Scheduler[T]) CancelWork() {
	if s.workCancel != nil {
		s.workCancel()
	}
}
