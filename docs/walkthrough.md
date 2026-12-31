# garden: code walkthrough

A line-by-line tour of how `queue.go` works, from the public API down to the
concurrency primitives. Read it after the [README](../README.md) if you want to
understand *why* each piece exists.

## Types and configuration

```go
type (
	WorkerFn[T any]     func(context.Context, T) error
	DeadLetterFn[T any] func(item T, err error, retries int)
	BackoffFn           func(int) time.Duration
)
```

Three function types define the whole knobs surface of the library:

- `WorkerFn` -- the actual work. It receives a context and one item, and returns an
  error when the work failed. The error is what drives the retry logic.
- `DeadLetterFn` -- a sink for work that never succeeded. Called with the item, the
  last error, and how many retries were made.
- `BackoffFn` -- maps the retry number to how long to sleep before trying again.

They are mutually independent so you can configure retries without a backoff, or a
dead-letter handler without retries, and everything still works.

```go
type queueJob[T any] struct {
	item      T
	attempts  int
	lastErr   error
	lastRetry time.Time
}
```

Note that the queue stores `queueJob`, not the bare item `T`. This is the key detail
that makes retries possible: when a job fails, it is re-queued **with its accumulated
attempt count**, so the next worker to pick it up knows how many times it has already
been tried. `lastErr` and `lastRetry` are internal bookkeeping about the previous
failure.

## The Queue struct

```go
type Queue[T any] struct {
	mu              sync.Mutex
	cond            *sync.Cond
	workersWG       sync.WaitGroup
	dispatchedItems chan queueJob[T]

	closed   bool
	draining bool

	internalCtx       context.Context
	internalCtxCancel context.CancelFunc
	workCtx           context.Context
	workCancel        context.CancelFunc

	jobs        []queueJob[T]
	pendingJobs atomic.Int64
	workerFn    func(context.Context, T) error
	workerCount int

	retriesEnabled bool
	maxRetries     int
	backoffFn      func(int) time.Duration
	onDeadLetterFn func(item T, err error, attempts int)

	// rate limit
	useRateLimit bool
	rateLimiter  *lib.RateLimiter
}
```

The struct mixes a few concerns:

1. **The input buffer**: `jobs` (`[]queueJob[T]`) guarded by `mu`, woken by `cond`.
2. **The fan-out**: `dispatchedItems` (a bounded channel) and `workersWG`, which tracks
   both the dispatcher and the worker goroutines.
3. **The policy knobs**: `maxRetries`, `backoffFn`, `onDeadLetterFn`, plus
   `retriesEnabled` and the `useRateLimit`/`rateLimiter` pair, configured via the
   chainable `With*` methods.
4. **The lifecycle plumbing**: `closed`/`draining` (two flavours of "no more pushes",
   read and written under `mu`) and `internalCtx`/`internalCtxCancel`, the queue's own
   context derived from the caller's `Serve(ctx)` context. A second pair,
   `workCtx`/`workCancel`, is the context handed to the workers.
5. **The bookkeeping**: `pendingJobs` (`atomic.Int64`), which counts how many *fresh*
   jobs are still outstanding -- this is what lets the dispatcher distinguish "the
   buffer is empty" from "the buffer is empty but retries are about to be re-queued".

## Construction and configuration

```go
func NewQueue[T any](fn WorkerFn[T], count int) *Queue[T] {
	if count <= 0 {
		panic("garden: worker count must be positive")
	}
	q := &Queue[T]{}
	q.cond = sync.NewCond(&q.mu)
	q.workerFn = fn
	q.workerCount = count
	return q
}
```

A queue starts inert -- no goroutines are spawned until `Serve`. `NewQueue` only stores
the worker function and the pool size, and panics if the size is not positive.
`sync.NewCond(&q.mu)` binds the condition variable
to the same mutex that protects `jobs`, which is required for `Wait`/`Broadcast` to work.

```go
func (q *Queue[T]) WithRetries(r int) *Queue[T] {
	q.maxRetries = r
	q.retriesEnabled = true
	return q
}
```

`WithRetries` does two things: it stores the limit and flips `retriesEnabled`. The flag
matters because `maxRetries` alone is ambiguous -- is retrying disabled because the limit
is 0, or is someone deliberately retrying zero times? With the flag, retries only ever
happen when the caller *asked* for them.

```go
func (q *Queue[T]) WithRateLimit(items int, interval time.Duration) *Queue[T] {
	q.rateLimiter = lib.NewRateLimiter(items, interval)
	q.useRateLimit = true
	return q
}
```

`WithRateLimit` installs a token-bucket limiter (see below) and remembers it. Each `With*`
method returns `*Queue[T]` for chaining:

```go
q := garden.NewQueue(sendEmail, 4).
	WithRetries(3).
	WithBackoff(exponential).
	OnDeadLetter(handleDead).
	WithRateLimit(10, time.Second)
```

There is no locking in these methods -- they are meant to be called once, on a fresh
queue, before `Serve`. The configuration is read by the workers, so mutating it
concurrently with running workers would be a data race.

## Pushing and popping: the slice buffer

```go
func (q *Queue[T]) stopped() bool {
	return q.closed || (q.internalCtx != nil && q.internalCtx.Err() != nil)
}

func (q *Queue[T]) pushJobInternal(j queueJob[T]) error {
	q.mu.Lock()
	if q.stopped() {
		q.mu.Unlock()
		return ErrQueueClosed
	}

	if q.draining && j.attempts == 0 {
		q.mu.Unlock()
		return ErrQueueDraining
	}

	// only accepted items are pending, and retries are already counted
	if j.attempts == 0 {
		q.pendingJobs.Add(1)
	}
	q.jobs = append(q.jobs, j)
	q.mu.Unlock()
	q.cond.Signal()
	return nil
}
```

`pushJobInternal` is the internal enqueue primitive, and `stopped` covers both an explicit
`Close` and a cancelled `Serve` context. The public `Push` wraps it with a fresh job
whose `attempts` start at zero:

```go
func (q *Queue[T]) Push(item T) error {
	newJob := queueJob[T]{
		item:     item,
		attempts: 0, // new job
	}
	return q.pushJobInternal(newJob)
}
```

Three details are worth stopping on:

- **The draining guard only rejects fresh jobs.** The condition is
  `q.draining && j.attempts == 0`. A retry (which carries `attempts > 0`) is still
  accepted during a drain, so in-flight work can be re-queued until the drain truly
  finishes. New external work, meanwhile, is refused with `ErrQueueDraining`.
- **`pendingJobs` counts accepted fresh jobs only.** It is incremented after both guards,
  so a refused push never leaves the counter waiting for a job that does not exist.
  Retries never touch it, because a retry is the *same* job still being tracked.
- **`cond.Signal()` wakes one waiting caller**, not all of them, because a single item
  only needs one consumer.

```go
func (q *Queue[T]) popJob() (queueJob[T], bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.jobs) == 0 && !q.stopped() && !q.draining {
		q.cond.Wait()
	}
	var zero queueJob[T]
	if q.stopped() || len(q.jobs) == 0 {
		return zero, false
	}
	job := q.jobs[0]
	q.jobs[0] = zero
	q.jobs = q.jobs[1:]
	if cap(q.jobs) > 64 && len(q.jobs) <= cap(q.jobs)/4 {
		newJobs := make([]queueJob[T], len(q.jobs), len(q.jobs)*2)
		copy(newJobs, q.jobs)
		q.jobs = newJobs
	}
	return job, true
}

func (q *Queue[T]) Pop() (T, bool) {
	job, status := q.popJob()
	if status {
		// the caller takes the item over, so a drain must not wait for it
		q.pendingJobs.Add(-1)
	}
	return job.item, status
}
```

`popJob` is the dequeuing side. Three idiomatic `sync.Cond` points worth noting:

1. **The guard loop.** `cond.Wait()` releases `mu` while sleeping and reacquires it
   before returning. Waiters must re-check the predicate in a loop, because Go's `Cond`
   (like pthreads) allows spurious wakeups regardless of `Signal`/`Broadcast`.
2. **The exit condition.** The loop exits when there is an item, or the queue is
   stopped, **or it is `draining` and the buffer ran out**. The `!q.draining` term is
   what makes a clean drain terminate. A stopped queue returns `(zero, false)` even with
   items still buffered: that is how they are discarded.
3. **O(1) dequeuing.** `q.jobs[1:]` drops the front element by reslicing the backing
   array instead of copying. The slot is zeroed first, so it does not keep the item
   alive, and the slice is reallocated once it is mostly empty.

The public `Pop` also decrements `pendingJobs`: the caller takes the item over, so no
drain should wait for it.

## The dispatcher and workers

```go
func (q *Queue[T]) startDispatcher(ctx context.Context) {
	q.dispatchedItems = make(chan queueJob[T], 100)
	q.workersWG.Go(func() {
		defer close(q.dispatchedItems)
		for {
			item, ok := q.popJob()
			if !ok {
				if q.isStopped() || q.pendingJobs.Load() == 0 {
					return
				}
				time.Sleep(10 * time.Millisecond)
				continue
			}
			select {
			case q.dispatchedItems <- item:
			case <-ctx.Done():
				return
			}
		}
	})
}
```

The dispatcher is the bridge between the unbounded buffer and the bounded channel. It
also allocates the channel (capacity 100) -- everything downstream depends on that
channel existing, so it is created where it is first used.

The loop is where `pendingJobs` earns its keep. A stopped queue makes the dispatcher
exit immediately. But during a *drain*, `popJob` can return `!ok` while retries are still
in flight: a failed job is about to re-queue itself, and if the dispatcher exits now,
that retry never gets processed. `pendingJobs` is still non-zero in that window, so the
dispatcher sleeps 10ms and pops again -- it only bails out when the counter hits zero,
meaning no fresh job is either queued, dispatched, or being retried.

The `select` makes the dispatcher cancellation-aware as well: if the context is done
*and* the channel is full, it bails out instead of blocking forever. When the dispatcher
returns, `defer close(q.dispatchedItems)` closes the channel, which terminates every
worker's `for job := range` loop.

`q.workersWG.Go` (the `WaitGroup.Go` helper added in Go 1.25) registers and runs the
function in a goroutine, so `workersWG.Wait()` covers the dispatcher too.

```go
func (q *Queue[T]) startWorkers() {
	for i := 0; i < q.workerCount; i++ {
		q.workersWG.Add(1)
		go func(id int, items <-chan queueJob[T]) {
			defer q.workersWG.Done()
			for job := range items {
				if q.useRateLimit && q.internalCtx.Err() == nil {
					// an error means the queue stopped, which is checked below
					_ = q.rateLimiter.Wait(q.internalCtx)
				}
				if q.internalCtx.Err() != nil {
					continue
				}
				q.processJob(job)
			}
		}(i, q.dispatchedItems)
	}
}
```

`startWorkers` spawns `workerCount` goroutines that all read from the same channel. Go's
channel semantics do the scheduling: each worker blocks on receive until the dispatcher
delivers a job, so work goes to whatever worker is free first.

Before each job, the worker optionally consults the rate limiter (see below). Once the
internal context is cancelled, the worker starts nothing else: it only empties the
channel, discarding the jobs that were already dispatched to it.

## Retries: processJob

```go
func (q *Queue[T]) processJob(job queueJob[T]) {
	err := q.workerFn(q.workCtx, job.item)

	// interrupted by the queue: the item neither succeeded nor failed
	if err != nil && q.workCtx.Err() != nil {
		return
	}

	if err != nil {
		if job.attempts < q.maxRetries && q.retriesEnabled {
			backoff := time.Duration(0)
			job.attempts++
			job.lastErr = err
			job.lastRetry = time.Now()

			if q.backoffFn != nil {
				backoff = q.backoffFn(job.attempts)
			}
			if backoff > 0 {
				select {
				case <-time.After(backoff):
				case <-q.internalCtx.Done():
					return
				}
			}

			// once stopped, the job is discarded like the ones still queued
			if q.internalCtx.Err() != nil {
				return
			}
			if err := q.retryJob(job); err != nil && q.internalCtx.Err() == nil {
				if q.onDeadLetterFn != nil {
					q.onDeadLetterFn(job.item, err, job.attempts)
				}
				q.pendingJobs.Add(-1)
			}
			return
		}
		if q.onDeadLetterFn != nil {
			q.onDeadLetterFn(job.item, err, job.attempts)
		}
		q.pendingJobs.Add(-1)
		return
	}
	q.pendingJobs.Add(-1)
}
```

This is the heart of the retry behaviour. Walk it case by case:

- **Interrupted** (an error returned after `workCtx` was cancelled): the item is neither
  retried nor sent to the dead-letter handler. It failed because the queue stopped it.
- **Success** (`err == nil`): `pendingJobs--` and the worker moves on. The job is gone
  from the queue.
- **Failure, retries left** (`attempts < maxRetries` **and** `retriesEnabled`): the
  attempt counter is bumped *first*, then a backoff delay is computed (`backoffFn` is
  optional, defaulting to zero) and slept before re-queuing. The job goes back through
  `retryJob` -- the same buffer it came from. That is what makes retries "just work": no
  separate retry channel, no infinite loop in the worker; the job rides the normal
  pipeline again.
- **Failure, exhausted** (`attempts >= maxRetries`, or retries never enabled): the
  dead-letter handler is invoked with the item, the last error, and the number of retries,
  `pendingJobs--`, and the job is dropped.

Four details are easy to miss:

1. **The counting semantics.** With `WithRetries(3)`, a job runs at most 4 times:
   attempts 0, 1, and 2 pass the `< 3` check (each followed by one re-queue), and the
   4th run -- `attempts == 3` -- falls through to the dead-letter path. Despite its name,
   `attempts` counts retries, so `OnDeadLetter` receives `3` after those 4 runs.
2. **`retriesEnabled` gates the whole path.** Unlike older versions where `maxRetries`
   alone decided, retrying now requires an explicit `WithRetries` call. A job pushed to a
   queue that never called `WithRetries` fails straight into the dead-letter handler.
3. **The backoff sleep is cancellation-aware.** It is not a bare `time.Sleep`: the
   `select` watches the internal context, so a `Close()` (hard shutdown) interrupts a
   long backoff immediately -- the worker returns and never re-queues the job.
4. **`pendingJobs` is decremented once per finished job**: success or dead letter. A job
   abandoned because the queue stopped is neither: it is discarded without calling
   `OnDeadLetter`, and the counter no longer matters.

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
func (q *Queue[T]) Serve(ctx context.Context) {
	newCtx, newCancel := context.WithCancel(ctx)
	q.mu.Lock()
	q.internalCtx = newCtx
	q.internalCtxCancel = newCancel
	q.workCtx, q.workCancel = context.WithCancel(context.WithoutCancel(q.internalCtx))
	q.mu.Unlock()
	// wakes the dispatcher when ctx is cancelled
	context.AfterFunc(newCtx, q.Close)

	q.startDispatcher(q.internalCtx)

	q.startWorkers()
}
```

`Serve` wires everything together:

1. **Derive the internal context.** The dispatcher, workers, backoff sleeps, and rate
   limiter all observe `internalCtx`, a child of the caller's `ctx`. It is stored under
   `mu` because `Push` reads it.
2. **Derive the worker context.** `workCtx` is what `workerFn` receives. It comes from
   `context.WithoutCancel`, so it keeps the values of `ctx` but not its cancellation or
   deadline: stopping the queue lets running items finish. Only `cancelWork` cancels
   it, when a shutdown deadline expires.
3. **Register `Close` with `context.AfterFunc`**, so cancelling the context also wakes a
   dispatcher blocked in `cond.Wait()`, which no context can interrupt by itself.
4. **Start the dispatcher**, which also allocates the bounded channel (capacity 100).
5. **Start the workers** so they are waiting on the channel.

```go
func (q *Queue[T]) Close() {
	q.mu.Lock()
	q.closed = true
	// cancelled under the lock, so whoever sees the queue closed also sees it
	if q.internalCtxCancel != nil {
		q.internalCtxCancel()
	}
	q.mu.Unlock()
	q.cond.Broadcast()
}
```

`Close` does two things. It sets the flag and cancels `internalCtx`, which wakes any
sleeping backoff or rate-limit wait. Then it **broadcasts** -- differently from `Push`'s
`Signal`: we want *every* blocked `popJob` to observe the closed flag and return `false`.

```go
func (q *Queue[T]) Shutdown(ctx context.Context) error {
	q.Close()
	done := make(chan struct{})
	go func() {
		q.workersWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		q.cancelWork()
		return ctx.Err()
	}
}

func (q *Queue[T]) cancelWork() {
	if q.workCancel != nil {
		q.workCancel()
	}
}
```

`Shutdown` is "fast shutdown": it closes immediately, discarding every item not yet
started, and then waits for the running ones to finish. The goroutine watching
`workersWG.Wait()` decouples the blocking wait from context cancellation -- `Wait` cannot
be interrupted, so it runs in the background and the `select` decides what to report.

If `ctx` wins, `cancelWork` asks the running items to stop. It checks for `nil` because
without `Serve` there is no worker context.

```go
func (q *Queue[T]) DrainAndShutdown(ctx context.Context) error {
	q.mu.Lock()
	// a queue which is already closed may still have items running
	closed := q.stopped()
	q.draining = true
	q.cond.Broadcast()
	q.mu.Unlock()

	done := make(chan struct{})
	go func() {
		q.workersWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		// closed before the drain, or before every item was processed
		if closed || (q.isStopped() && q.pendingJobs.Load() > 0) {
			return ErrQueueClosed
		}
		q.Close()
		return nil
	case <-ctx.Done():
		// closed first, so that a freed worker does not start another item
		q.Close()
		q.cancelWork()
		return ctx.Err()
	}
}
```

`DrainAndShutdown` is the graceful counterpart. The differences from `Shutdown`:

- It sets `draining` instead of `closed`, and **broadcasts immediately** so any blocked
  `popJob` wakes up and re-checks its predicate. Meanwhile `Push` starts returning
  `ErrQueueDraining`, but retries are still accepted.
- The dispatcher relies on `pendingJobs`: "buffer empty, counter zero" means the drain is
  done; "buffer empty, counter non-zero" means a retry may still be re-queued.
- Every path closes the queue. On timeout, `Close()` comes **before** `cancelWork()`:
  otherwise a worker freed by the cancellation could start another item.
- `ErrQueueClosed` is returned if something else stopped the queue before the drain
  finished, such as cancelling the `Serve` context. It still waits for the running items.

That draining state is what separates this shutdown from a hard close: the queue accepts
no *new* work but finishes the work it already committed to, including retries.
