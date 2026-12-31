# garden

![Go](https://img.shields.io/badge/go-%2300ADD8.svg?style=for-the-badge&logo=go&logoColor=white)

Background job processing for Go, with retries, backoff, dead letters, rate limiting
and graceful shutdown. It runs inside your own process and has zero dependencies.

The name is a reminder that this is meant for gardens, not factories: a script, a CLI, a
small service or a side project, where running a message broker would be too much. If you
are building a distributed system which processes millions of jobs per second, this is
not the tool.

There are two queues:

- `Queue` keeps the items in memory.
- `PersistentQueue` also records the state of each item through hooks you write, in the
  storage of your choice.

[garden-send](https://github.com/dias-andre/garden-send) is a proof of concept built on
garden: it sends an e-mail campaign and uses `PersistentQueue` to keep the delivery state
of each recipient in PostgreSQL. It was the library's first test from the outside, and
the problems it found with configuration, rate limiting and draining have been fixed.

## Installation

```
go get github.com/dias-andre/garden
```

Requires Go 1.27 or later (generics). No external dependencies.

## Quick start

```go
package main

import (
 "context"
 "fmt"
 "time"

 "github.com/dias-andre/garden"
)

func main() {
 q := garden.NewQueue(func(ctx context.Context, item string) error {
  fmt.Println("processing:", item)
  time.Sleep(100 * time.Millisecond)
  return nil
 }, 3) // 3 workers

 ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
 defer cancel()

 q.Serve(ctx)

 for i := 0; i < 10; i++ {
  _ = q.Push(fmt.Sprintf("job-%d", i))
 }

 if err := q.DrainAndShutdown(ctx); err != nil {
  fmt.Println("shutdown failed:", err)
 }
 fmt.Println("all done")
}
```

### The worker context

The worker receives a context as its first argument. Pass it on to HTTP requests,
database queries and anything else which can be cancelled.

It keeps the values of the `Serve` context, but not its cancellation or deadline, so
running items can finish when the queue stops. It is cancelled only when the deadline of
`Shutdown` or `DrainAndShutdown` expires:

| Event | Items not started | Running items |
|---|---|---|
| `Serve` context cancelled, or `Close()` | discarded | finish |
| `Shutdown(ctx)` | discarded | finish while `ctx` is not done |
| `DrainAndShutdown(ctx)` | processed while `ctx` is not done | finish while `ctx` is not done |
| deadline of either one expires | discarded | their context is cancelled |

Cancellation is cooperative: a worker which ignores the context keeps running. If the
worker returns an error after its context is cancelled, the item counts as interrupted.
It is not retried and `OnDeadLetter` is not called; in a `PersistentQueue` it gets no
commit and stays pending.

To limit a single item, derive a context inside the worker with `context.WithTimeout`.
Such a timeout is an ordinary failure, so the item is retried as usual.

### Retries and dead letters

`WorkerFn` may return an error for a failed item. garden can retry it with backoff
and, once the retries are exhausted, hand it to a dead-letter handler:

```go
q := garden.NewQueue(sendEmail, 4). // sendEmail(ctx context.Context, item Email) error
 WithRetries(3).
 WithBackoff(func(attempt int) time.Duration {
  return time.Duration(1<<attempt) * time.Second // 1s, 2s, 4s
 }).
 OnDeadLetter(func(item Email, err error, retries int) {
  log.Printf("email %q failed after %d retries: %v", item.Subject, retries, err)
 })
```

Some errors cannot be fixed by trying again, such as an SMTP 5xx reply. Return them
wrapped with `garden.Permanent` to fail at once:

```go
if isRejected(err) {
 return garden.Permanent(err)
}
```

`OnDeadLetter` and `CommitFailed` receive the error, and `errors.Is` and `errors.As`
still see the original one.

### Rate limiting

To cap how fast work is processed, register a rate limit with `WithRateLimit`. This is
a global limit across the whole pool, not per worker:

```go
q := garden.NewQueue(fetchURL, 8).
 WithRateLimit(10, time.Second) // at most 10 items per second

ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()

q.Serve(ctx)

for _, url := range urls {
 _ = q.Push(url)
}
if err := q.DrainAndShutdown(ctx); err != nil {
 log.Fatal("shutdown failed:", err)
}
```

## How it works

The core idea is a two-stage pipeline: an unbounded slice buffer feeds a bounded
channel, which fans out to a fixed pool of workers.

```
Push(item)                Pop()                dispatchedItems            workers
   |                        |                         |                       |
   +--> items []T -------> chan T (cap 100) ------> processJob(item) x N
        (slice + mutex         (dispatcher
         + cond)               goroutine)
```

### Docs

If you want to understand *why* each piece exists -- the choice of `sync.Cond` over a
plain channel, the retry counting semantics, how the drain knows when it is truly
finished -- there is a line-by-line code walkthrough in
[docs/walkthrough.md](docs/walkthrough.md). It goes from the public API of `Queue`
down to the concurrency primitives.

### Stage 1: the slice buffer

When you call `Push(item)`, the item is appended to an internal slice (`[]T`). This
slice is protected by a mutex and coordinated with a condition variable (`sync.Cond`).

The important thing here is that **Push never blocks**. You can push as many items as
you want and the producer keeps running. The slice acts as a buffer that absorbs bursts
of work faster than the workers can consume them.

On the other side, `Pop()` blocks (via `cond.Wait()`) when the slice is empty. When
`Push()` adds an item, it calls `cond.Signal()` to wake up a blocked `Pop()`.

Why not just use a channel directly? Because a channel has a fixed capacity. If the
channel is full, the producer blocks. With the slice approach, producers are always
free to push, and the dispatcher goroutine pulls from the slice at whatever rate the
channel allows.

### Stage 2: the dispatcher and workers

`Serve(ctx)` sets up the second stage. A single dispatcher goroutine takes items from
the buffer and sends each one into a bounded channel. This channel is where the actual
concurrency happens. `Queue` and `PersistentQueue` share this scheduler.

```go
// simplified dispatcher loop
go func() {
    defer close(dispatchedJobs)
    for {
        job, ok := source.Next(ctx) // blocks until there is a job
        if !ok {
            return // closed, or drained
        }
        dispatchedJobs <- job // blocks if the channel is full
    }
}()
```

The channel is shared among N worker goroutines. Go's channel semantics handle the
load balancing -- whichever worker is free picks up the next item:

```go
// simplified worker
go func() {
    for job := range dispatchedJobs {
        if useRateLimit && ctx.Err() == nil {
            _ = limiter.Wait(ctx)
        }
        if ctx.Err() != nil {
            continue // stopped: discard what was already dispatched
        }
        processJob(job)
    }
}()
```

This is the standard fan-out pattern. The channel capacity controls how many items can
wait between the dispatcher and the workers: 100 in `Queue`, and one per worker in
`PersistentQueue`.

### Stage 3: retries and dead letters

Once a worker receives a job, it runs it through `processJob`. If the worker function
returns an error and retries are configured, the job is re-queued -- back into the same
buffer, right where it started -- with its attempt counter incremented.

```go
// simplified processJob
func processJob(job queueJob) {
    err := workerFn(workCtx, job)
    if err == nil {
        onSuccess(job)
        return
    }
    if workCtx.Err() != nil {
        return // interrupted: neither retried nor dead-lettered
    }
    if source.CanRetry(job, err) {
        backoff(job)          // cancellation-aware
        if ctx.Err() != nil {
            return // stopped: discard the job
        }
        source.EnqueueRetry(ctx, job, err)
        return
    }
    onFailure(job, err) // calls OnDeadLetter
}
```

Re-queueing is what makes retries work without any extra machinery: the job goes
through the exact same pipeline as a freshly pushed item, so it is naturally processed
by whichever worker finishes next. A drain still accepts retries, so it keeps retrying
in-flight work. The backoff sleep is also interrupted by shutdown, so a hard close
never waits out a long delay.

### Graceful shutdown

When the context passed to `Serve` is cancelled, the queue calls `Close()` on itself.
This sets a `closed` flag, broadcasts to all blocked `Pop()` calls, and cancels the
queue's internal context (which also aborts any sleeping backoff or rate-limit wait).
Running items finish, since their context is not cancelled, and the ones not yet started
are discarded.

There are two ways to stop a running queue:

- **`Shutdown(ctx)`** closes the queue immediately and waits for in-flight workers to
  finish, discarding items not yet dispatched. If the context deadline expires first, it
  cancels the context of the running items and returns the error.
- **`DrainAndShutdown(ctx)`** enters draining mode first: new `Push()` calls are
  rejected with `ErrQueueDraining`, but every remaining item -- plus anything re-queued
  by retries -- is processed before the workers stop. A counter of pending
  items lets the dispatcher tell "empty buffer" from "empty buffer with retries still to
  be re-queued".
  If the deadline expires, it forces a `Close()`, cancels the context of the running
  items and returns the error.

To process everything before stopping, call `DrainAndShutdown` without cancelling the
`Serve` context first. Its own context bounds how long the drain may take:

```go
q.Serve(context.Background())

// push some items...
_ = q.Push("work-1")
_ = q.Push("work-2")

ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()
if err := q.DrainAndShutdown(ctx); err != nil {
    log.Println("drain failed:", err)
}
```

## Persistent queue

`PersistentQueue` is for work whose state must outlive the process. It records each item
as pending, succeeded or failed through hooks you write, so the storage is your choice:
SQLite, Postgres, a data lake, a file. The queue stores nothing by itself. It is still
under development.

```go
q, err := garden.NewPersistentQueue(sendEmail, 4, garden.PersistentHooks[Email]{
 CommitPending: repo.MarkPending, // func(ctx context.Context, item Email) error
 CommitSuccess: repo.MarkSent,    // func(ctx context.Context, item Email) error
 CommitFailed:  repo.MarkFailed,  // func(ctx, item Email, err error, retries int) error
 OnHookError: func(_ context.Context, item Email, err error) {
  log.Printf("could not save %q: %v", item.Subject, err)
 },
})
if err != nil {
 return err
}

// recover what a previous run left behind
pending, err := repo.LoadPending(ctx)
if err != nil {
 return err
}
if err := q.Restore(pending...); err != nil {
 return err
}

q.Serve(ctx)
if err := q.Push(newEmail); err != nil { // calls CommitPending, then queues
 return err
}
```

`WithRetries`, `WithBackoff` and `WithRateLimit` work as in `Queue`.

- `CommitSuccess` is required. Without `CommitFailed`, failed items stay pending in your
  store and would be restored again.
- `CommitPending` can be left out if the queue is fed only by `Restore`. `Push` returns
  an error without it.
- Workers call the hooks concurrently, so they must be safe for that.
- When the queue stops, running items finish. The others get no commit and stay pending,
  as do the ones interrupted by an expired deadline.
- An item can run more than once, for instance if the process dies before
  `CommitSuccess`. Make the worker tolerate that.

### Shutting down on Ctrl+C

Do not pass the signal context to `Serve` if the queued items should still be processed:
cancelling it closes the queue and discards them. Serve with another context, wait for
the signal and then drain:

```go
interrupted, stop := signal.NotifyContext(context.Background(), os.Interrupt)
defer stop()

q.Serve(context.Background())
if err := q.Restore(pending...); err != nil {
	return err
}

<-interrupted.Done()
stop() // a second Ctrl+C kills the process

ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()
if err := q.DrainAndShutdown(ctx); err != nil {
	log.Println("drain:", err)
}
```

Use `DrainAndShutdown` to finish what is queued, and `Shutdown` to finish only what is
running. With a `PersistentQueue` the items left behind stay pending in your store, so
`Shutdown` is often enough.

### Why there is no read hook

The hooks only write. To read pending items, query your store and call `Restore`, which
queues them without calling `CommitPending` again.

A read hook would make the queue decide when to read, how to page through the results
and what to do when reading fails. Those choices depend on the storage, so they stay in
your code, and the library stays small.

To consume items written by other processes, call `Restore` periodically. Your query must
then claim the items it returns, for example by marking them as running, or the same item
will be queued twice.

## API

### `NewQueue[T any](fn WorkerFn[T], count int) *Queue[T]`

Creates a new queue. `fn` is the function each worker calls for every item, with the
signature `func(ctx context.Context, item T) error` (see
[The worker context](#the-worker-context)). `count` is the number of worker goroutines,
and `NewQueue` panics if it is not positive.

### `(*Queue).WithRetries(r int) *Queue[T]`

Sets the maximum number of retries for failed items. Default is `0` (no retries): a
failed item is handed straight to the dead-letter handler. Config methods are chainable
and must be called before `Serve`.

### `(*Queue).WithBackoff(b BackoffFn) *Queue[T]`

Sets the delay function used between retries. `BackoffFn` receives the attempt number
and returns the `time.Duration` to sleep. Defaults to no delay.

### `(*Queue).OnDeadLetter(dt DeadLetterFn[T]) *Queue[T]`

Sets the handler called when an item exhausts all retries. `DeadLetterFn` receives the
item, the last error, and the number of retries made (`0` if the item ran only once).
No-op by default.

### `(*Queue).WithRateLimit(items int, interval time.Duration) *Queue[T]`

Limits processing to `items` jobs per `interval` across the whole pool. Starts are spread
over the interval (`10` per second means one every 100ms). Implemented with
a token-bucket limiter; workers wait on the bucket before each job. Cancellation-aware.
Panics if `items` or `interval` is not positive.

### `Permanent(err error) error`

Marks an error returned by a worker so that the item is not retried, in either queue.
`Permanent(nil)` returns `nil`.

### `Push(item T) error`

Adds an item to the queue. Returns an error wrapping `ErrQueueClosed` if the queue has
been closed, or `ErrQueueDraining` during a drain. Under normal operation, this never
blocks.

### `Pop() (T, bool)`

Removes and returns the next item from the queue. Blocks until an item is available or
the queue is closed/draining. Returns `(zero, false)` when the queue is closed or no items
remain.

### `Serve(ctx context.Context)`

Starts the dispatcher and worker goroutines. Call this once, after pushing initial items
or before pushing -- it does not matter, since Push never blocks. Cancelling `ctx` closes
the queue.

### `Shutdown(ctx context.Context) error`

Closes the queue immediately and blocks until all in-flight workers finish, up to the
context deadline. Items not yet dispatched are discarded. On timeout, cancels the context
of the running items and returns `ctx.Err()`.

### `DrainAndShutdown(ctx context.Context) error`

Gracefully processes every remaining item before stopping the workers. New `Push()` calls
are rejected with `ErrQueueDraining`. If the deadline expires before the drain completes,
closes the queue, cancels the context of the running items and returns `ctx.Err()`. If
the queue was closed first, it waits for the running items and returns `ErrQueueClosed`.

## PersistentQueue API

### `NewPersistentQueue[T any](fn func(context.Context, T) error, count int, h PersistentHooks[T]) (*PersistentQueue[T], error)`

Creates a queue which runs `fn` with `count` workers. Returns an error if `count` is not
positive, or if `CommitSuccess` is missing.

### `PersistentHooks[T]`

| Hook | Required | Called |
|---|---|---|
| `CommitPending(ctx, item) error` | only for `Push` | by `Push`, before the item is queued |
| `CommitSuccess(ctx, item) error` | yes | after the worker succeeds |
| `CommitFailed(ctx, item, err, retries) error` | no | after the last attempt fails |
| `OnHookError(ctx, item, err)` | no | when `CommitSuccess` or `CommitFailed` returns an error |

### `WithRetries(r int)`, `WithBackoff(b)`, `WithRateLimit(items, interval)`

Chainable, and must be called before `Serve`. They behave as in `Queue`: at most `r`
retries, `b` receives the retry number starting at `1`, and the rate limit applies to the
whole pool.

### `Push(item T) error`

Calls `CommitPending`, then queues the item. If the hook fails, its error is returned and
the item does not run. Returns `ErrQueueClosed` or `ErrQueueDraining`, without calling
the hook, if the queue no longer accepts items. If the queue closes while the hook is
running, `Push` returns `nil` and the item stays pending in the store.

### `Restore(items ...T) error`

Queues items which are already pending, without calling `CommitPending`. Accepts all
items or none, and returns `ErrQueueClosed` or `ErrQueueDraining` in the latter case. It
can be called before or after `Serve`. Duplicates are not detected.

### `Serve(ctx context.Context)`

Starts the workers and returns immediately. Call it once. Cancelling `ctx` closes the
queue.

### `Shutdown(ctx context.Context) error`

Closes the queue: running items finish, backoffs are interrupted and nothing else
starts. The remaining items stay pending. If `ctx` is done first, cancels the context of
the running items and returns `ctx.Err()`.

### `DrainAndShutdown(ctx context.Context) error`

Rejects new items and waits until all accepted ones succeed or fail. On timeout, closes
the queue, cancels the context of the running items and returns `ctx.Err()`. Returns
`ErrQueueClosed` if it was closed before the drain finished, after the running items finish. Call it after `Serve`: without workers, nothing is processed.

## FAQ

**Q: Why the name "garden"?**
Because gardens are small, personal, and self-contained. This library is not meant for
large-scale distributed job processing. It is for the kind of project where you have a
handful of things to do and want a clean way to do them in parallel.

**Q: Can I push items after calling Serve?**
Yes. Push works at any time before Close. The dispatcher will pick up new items as they
appear in the slice.

**Q: What happens if a worker returns an error?**
If `WithRetries` is configured, the item is re-queued and processed again, with a backoff
delay in between. Once the attempt limit is reached, `OnDeadLetter` is called (or the
error is silently dropped if no handler is set). Without retries, the dead-letter handler
runs immediately on the first failure.

**Q: How many times will a job be attempted with `WithRetries(3)`?**
Four: the initial attempt plus three retries. `WithBackoff` receives the number of the
retry about to run, starting at `1`, and `OnDeadLetter` receives the number of retries
made, here `3`.

**Q: Can I rate limit the workers?**
Yes, with `WithRateLimit(items, interval)`. It is a global cap, regardless of how many
workers there are, and job starts are spread over the `interval`. Above 100 jobs per
second it may be exceeded by about 1%. The limiter is a token bucket and is
cancellation-aware.

**Q: What is the channel capacity and can I change it?**
The dispatch channel has a fixed capacity of 100. This is hardcoded. For a garden-sized
tool, 100 items in flight is more than enough. If you need a different value, it would
be a one-line change in `queue.go`.

**Q: Is this safe for concurrent use?**
Yes. `Push` is safe to call from multiple goroutines. `Serve`, `Shutdown`, and
`DrainAndShutdown` should be called once from a single goroutine.

**Q: What happens if I call Shutdown/DrainAndShutdown without Serve?**
They return immediately since no goroutines are tracked in the WaitGroup (or, for a drain,
after closing the queue). No panic, no deadlock.

**Q: What happens if I call Push after Close?**
You get an error wrapping `ErrQueueClosed`.

## Tests

The tests cover, for `Queue` and `PersistentQueue`:

- FIFO order and exactly-once processing under load;
- retries, backoff and the dead-letter handler;
- the global rate limit;
- stopping through `Close`, context cancellation and drain timeout, including during a
  backoff or a rate-limit wait;
- drains after a rejected `Push` or a `Pop`, and without `Serve`;
- when the worker context is cancelled and what happens to interrupted items;
- the state saved through the hooks, including restarts and storage failures.

Run the tests with:

```
go test -v -race ./...
```

The `-race` flag is recommended to catch any concurrency issues.

## License

MIT