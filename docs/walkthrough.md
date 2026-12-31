# garden: code walkthrough

A tour of how `Queue` works, from the public API down to the concurrency primitives, and
of what `PersistentQueue` adds to it.
Read it after the [README](../README.md) if you want to understand *why* each piece
exists.

The code is split in layers, and `PersistentQueue` shares all but the first:

| File | Role |
|---|---|
| `queue.go` | public API of `Queue` |
| `engine.go` | lifecycle: serving and shutting down |
| `source.go` | the input buffer and the state of the queue |
| `internal/scheds/scheduler.go` | dispatcher, workers and retries |
| `internal/lib` | FIFO and rate limiter |

## Types and configuration

```go
type (
	WorkerFn[T any]     func(context.Context, T) error
	DeadLetterFn[T any] func(item T, err error, retries int)
	BackoffFn           func(int) time.Duration
)
```

- `WorkerFn` -- the actual work. It receives a context and one item, and returns an
  error when the work failed. The error is what drives the retry logic.
- `DeadLetterFn` -- a sink for work that never succeeded. Called with the item, the
  last error, and how many retries were made.
- `BackoffFn` -- maps the retry number to how long to sleep before trying again.

```go
type queueJob[T any] struct {
	item      T
	attempts  int
	lastErr   error
	lastRetry time.Time
}
```

The queue stores `queueJob`, not the bare item `T`. This is what makes retries possible:
a failed job is re-queued **with its accumulated attempt count**.

```go
type Queue[T any] struct {
	engine engine[T]
}

type engine[T any] struct {
	source    *localSource[T]
	scheduler *scheds.Scheduler[queueJob[T]]
}
```

`Queue` only holds an `engine`, which pairs the **source**, where items wait, with the
**scheduler**, which runs them. The configuration methods write into one of the two:

```go
func NewQueue[T any](fn WorkerFn[T], count int) *Queue[T] {
	if count <= 0 {
		panic("garden: worker count must be positive")
	}
	q := &Queue[T]{engine: newEngine(fn, count)}
	q.engine.scheduler.Buffer = dispatchBuffer
	return q
}

func (q *Queue[T]) WithRetries(r int) *Queue[T] {
	q.engine.source.maxRetries = r
	return q
}

func (q *Queue[T]) OnDeadLetter(dt func(item T, err error, retries int)) *Queue[T] {
	q.engine.scheduler.OnFailureHook = nil
	if dt != nil {
		q.engine.scheduler.OnFailureHook = func(_ context.Context, job queueJob[T], err error) {
			dt(job.item, err, job.attempts)
		}
	}
	return q
}
```

A queue starts inert: no goroutines are spawned until `Serve`. These methods do not
lock, so call them before `Serve`.

## The source: buffer and state

```go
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
```

`fifo` is a slice-backed queue, so producers never block. `mu` guards it and the flags,
and `cond` wakes whoever is waiting for an item. `pending` counts the accepted items
which have not finished: it tells "the buffer is empty" from "the buffer is empty, but a
retry may still arrive". It is atomic so that workers can finish items without
competing for the lock.

```go
func (s *localSource[T]) accepting() error {
	if s.stopped() {
		return ErrQueueClosed
	}
	if s.draining {
		return ErrQueueDraining
	}
	return nil
}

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
```

- `add` takes new items (`Push`, `Restore`). It refuses them once the queue is closed or
  draining, and counts them as pending.
- `pushJob` takes a job which is already counted, such as a retry. It is accepted during
  a drain.

```go
func (s *localSource[T]) Done(queueJob[T]) {
	if s.pending.Add(-1) > 0 {
		return
	}
	// locked, so a waiter cannot miss this between its check and its Wait
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cond.Broadcast()
}
```

`Done` only takes the lock for the last pending item. Locking before the broadcast
matters: a waiter which has just read the counter is guaranteed to be inside `Wait`.

```go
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
```

Both block on the condition variable, in a loop, because Go's `Cond` requires the
predicate to be checked again after waking up. They differ in when they give up:

- `Next` feeds the scheduler. During a drain it keeps waiting while items are pending.
- `take` backs the public `Pop`. The caller takes the item over, so it stops being
  pending, and an empty buffer during a drain ends the wait.

A stopped queue returns `false` even with items still buffered: that is how they are
discarded.

## The scheduler

```go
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
```

`Start` spawns one dispatcher and `WorkerCount` workers. The dispatcher moves jobs from
the source to a bounded channel (capacity 100 for `Queue`). When the source has no more
jobs, it closes the channel, which ends every worker's `range` loop.

Once `ctx` is cancelled, a worker starts nothing else: it only empties the channel,
discarding the jobs already dispatched.

## Retries: processJob

```go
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
```

- **Success**: the success hook runs, if there is one, and the job is done.
- **Interrupted** (an error returned after `workCtx` was cancelled): neither retried nor
  reported as failed.
- **Permanent failure** (an error wrapped with `Permanent`): `CanRetry` refuses it, so
  it goes straight to the failure hook.
- **Failure with retries left**: the worker waits for the backoff and re-queues the job
  through the same buffer. If the queue stops meanwhile, the job is discarded.
- **Failure without retries left**: the failure hook runs, which is `OnDeadLetter` in
  `Queue`.

With `WithRetries(3)` a job runs at most 4 times. `attempts` counts retries, so
`OnDeadLetter` receives `3` after those 4 runs.

```go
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

func (e engine[T]) setBackoff(b func(int) time.Duration) {
	if b == nil {
		e.scheduler.OnBackoffHook = nil
		return
	}
	e.scheduler.OnBackoffHook = func(job queueJob[T], ctx context.Context) {
		// attempts is incremented only when the job is re-enqueued
		if backoff := b(job.attempts + 1); backoff > 0 {
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
			}
		}
	}
}
```

## Rate limiting

```go
const burstWindow = 10 * time.Millisecond

type RateLimiter struct {
	mu         sync.Mutex
	tokens     float64
	maxTokens  float64
	fillRate   float64
	lastUpdate time.Time
}

func NewRateLimiter(limit int, interval time.Duration) *RateLimiter {
	// a zero rate would make Wait compute an overflowing delay and not wait at all
	if limit <= 0 || interval <= 0 {
		panic("garden: rate limit items and interval must be positive")
	}
	rate := float64(limit) / interval.Seconds()
	// The bucket holds a single token, so starts are spaced out instead of coming
	// in a burst of limit followed by the refill. At high rates it holds 10ms
	// worth of tokens, or the lateness of the timers would lower the throughput.
	burst := max(1, rate*burstWindow.Seconds())
	return &RateLimiter{
		tokens:     burst,
		maxTokens:  burst,
		fillRate:   rate,
		lastUpdate: time.Now(),
	}
}

func (r *RateLimiter) Wait(ctx context.Context) error {
	r.mu.Lock()

	now := time.Now()
	elapsed := now.Sub(r.lastUpdate).Seconds()

	if elapsed > 0 {
		r.tokens += elapsed * r.fillRate
		if r.tokens > r.maxTokens {
			r.tokens = r.maxTokens
		}
		r.lastUpdate = now
	}

	r.tokens -= 1.0

	var waitTime time.Duration
	if r.tokens < 0 {
		deficit := -r.tokens
		waitTime = time.Duration((deficit / r.fillRate) * float64(time.Second))
	}

	r.mu.Unlock()

	if waitTime > 0 {
		select {
		case <-time.After(waitTime):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}
```

The limiter lives in `internal/lib/rate_limiter.go`. This is a classic **token bucket**, and it is small enough to hold in one head:

- The bucket holds a single token (`burst`), so a pool cannot start `limit` jobs at once
  and then keep going as the bucket refills. Above 100 jobs per second it holds 10ms
  worth of tokens, to absorb the lateness of the timers.
- Before each job, the worker consumes one token. Tokens refill continuously at
  `fillRate = limit / interval` per second, capped at `maxTokens` so the bucket never
  grows beyond a full burst.
- If the bucket is empty the worker must wait `deficit / fillRate` seconds -- the time
  needed to earn the token back. Because every worker in the pool calls `Wait`, the
  *total* throughput is capped: with `WithRateLimit(10, time.Second)`, five workers
  together still start no more than ten jobs per second.
- The wait is cancellation-aware: if the internal context is done, `Wait` returns
  `ctx.Err()` and the worker discards the job instead of sleeping through the shutdown.

The trade-off is the mirror of the backoff one: while a worker is waiting on the bucket
it is not doing other work, but the cap is exactly what was asked for.

## Serve and shutdown

```go
func (e engine[T]) serve(ctx context.Context) {
	e.scheduler.Start(e.source.start(ctx))
}

func (s *localSource[T]) start(parent context.Context) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithCancel(parent)
	s.ctx, s.cancel = ctx, cancel
	context.AfterFunc(ctx, s.close)
	return ctx
}
```

There are two contexts for two questions:

- the one derived in `start` answers "may another item start?". It is cancelled with the
  `Serve` context or by `Close`, and `context.AfterFunc` closes the source so that a
  waiting dispatcher wakes up;
- `workCtx`, created in `Start` with `context.WithoutCancel`, is what the worker
  function receives. It keeps the values of the `Serve` context, and only `CancelWork`
  cancels it.

```go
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

func (e engine[T]) shutdown(ctx context.Context) error {
	e.source.close()
	select {
	case <-e.wait():
		return nil
	case <-ctx.Done():
		e.scheduler.CancelWork()
		return ctx.Err()
	}
}
```

`Shutdown` closes the queue and waits for the running items. If `ctx` wins,
`CancelWork` asks them to stop.

```go
func (e engine[T]) drainAndShutdown(ctx context.Context) error {
	// a queue which is already closed may still have items running
	closed := e.source.enableDraining() != nil
	// the source is closed on every path, which also releases its context
	defer e.source.close()

	select {
	case <-e.wait():
		// closed before the drain, or before every item was processed
		if closed || e.source.abandoned() {
			return ErrQueueClosed
		}
		return nil
	case <-ctx.Done():
		// closed first, so that a freed worker does not start another item
		e.source.close()
		e.scheduler.CancelWork()
		return ctx.Err()
	}
}

func (e engine[T]) wait() <-chan struct{} {
	done := make(chan struct{})
	go func() {
		e.scheduler.WaitRoutines()
		close(done)
	}()
	return done
}
```

`DrainAndShutdown` sets `draining` instead of `closed`: new items are refused, while the
accepted ones and their retries are still processed. On timeout the source is closed
**before** `CancelWork`, or a worker freed by the cancellation could start another item.
`ErrQueueClosed` means something else stopped the queue before the drain finished.

## PersistentQueue

`PersistentQueue` uses the same source, engine and scheduler as `Queue`. What it adds is
the calls to your hooks, so that the state of each item survives the process.

```go
func NewPersistentQueue[T any](fn func(context.Context, T) error, count int, h PersistentHooks[T]) (*PersistentQueue[T], error) {
	if count <= 0 {
		return nil, errors.New("count must be positive")
	}
	if h.CommitSuccess == nil {
		return nil, errors.New("CommitSuccess is required")
	}

	sq := &PersistentQueue[T]{engine: newEngine(fn, count), hooks: h}

	sq.engine.scheduler.OnSuccessHook = func(ctx context.Context, qj queueJob[T]) {
		ctx = context.WithoutCancel(ctx)
		if err := sq.hooks.CommitSuccess(ctx, qj.item); err != nil {
			sq.hookError(ctx, qj.item, fmt.Errorf("commit success: %w", err))
		}
	}

	if sq.hooks.CommitFailed != nil {
		sq.engine.scheduler.OnFailureHook = func(ctx context.Context, qj queueJob[T], err error) {
			ctx = context.WithoutCancel(ctx)
			if hookErr := sq.hooks.CommitFailed(ctx, qj.item, err, qj.attempts); hookErr != nil {
				sq.hookError(ctx, qj.item, fmt.Errorf("commit failed: %w", hookErr))
			}
		}
	}

	return sq, nil
}
```

The result of an item is reported through two points of the scheduler: `OnSuccessHook`
calls `CommitSuccess`, and `OnFailureHook` calls `CommitFailed`. Both hooks get a context
which is not cancelled with the queue, so the last results can still be saved. An item
which is discarded or interrupted reaches neither, and stays pending.

```go
func (sq *PersistentQueue[T]) Push(item T) error {
	if sq.hooks.CommitPending == nil {
		return errors.New("Push requires the CommitPending hook")
	}
	source := sq.engine.source
	if err := source.reserve(); err != nil {
		return err
	}
	job := queueJob[T]{item: item}
	if err := sq.hooks.CommitPending(source.hookContext(), item); err != nil {
		source.Done(job)
		return err
	}
	// The queue may have been closed meanwhile. The item is already committed,
	// so it stays pending in the store.
	if err := source.pushJob(job); err != nil {
		source.Done(job)
	}
	return nil
}
```

`Push` records the item before queuing it, in three steps:

1. `reserve` counts the item as pending, so that a drain waits for it while the hook is
   still running.
2. `CommitPending` saves it. If that fails, the reservation is released and the item
   never runs.
3. `pushJob` queues it. It is accepted during a drain, as the item is already counted.

```go
func (sq *PersistentQueue[T]) Restore(items ...T) error {
	jobs := make([]queueJob[T], len(items))
	for i, item := range items {
		jobs[i] = queueJob[T]{item: item}
	}
	return sq.engine.source.add(jobs...)
}
```

`Restore` queues items which the store already has as pending, so it calls no hook. It is
how a new run picks up what a previous one left behind. The queue never reads the store
itself, and does not detect duplicates.

