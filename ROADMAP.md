# Roadmap

Most entries come from building [garden-send](https://github.com/dias-andre/garden-send),
a proof of concept using `PersistentQueue`. There are no dates, and the solutions below
are ideas, not final designs. While garden is at `v0.x`, a minor release may change the
API.

"Breaks API" means that existing code would stop compiling. Changes in behaviour are
pointed out separately.

## v0.2.0 (priority)

### Permanent errors

- **Applies to:** both queues
- **Problem:** every error is retried, including ones which can never succeed, such as an
  SMTP 5xx reply.
- **Idea:** the worker returns `garden.Permanent(err)` to fail at once. `errors.Is` and
  `errors.As` still see the original error.
- **Breaks API:** no.

### Backoff without holding the worker

- **Applies to:** both queues
- **Problem:** a worker sleeps during the backoff, so a few failing items can stall the
  whole pool.
- **Idea:** schedule the retry and free the worker. A drain still waits for scheduled
  retries, and stopping discards them as it does now.
- **Breaks API:** no. Behaviour changes: other items run while a retry waits.

### Retry information

- **Applies to:** both queues, except where noted
- **Problem:** nothing is reported between attempts, and in `PersistentQueue`
  `CommitSuccess` gets no retry count and `Restore` starts the retries from zero.
- **Idea:** an optional `OnRetry` hook with the item, the error and the retry number,
  which lets the store keep the count. A separate restore method would accept that count
  (`PersistentQueue` only). `CommitSuccess` keeps its signature.
- **Breaks API:** no.

### Optional `CommitPending`

- **Applies to:** `PersistentQueue`
- **Problem:** it is required even when the queue is only fed by `Restore`.
- **Idea:** accept a nil hook, and make `Push` return an error without it, so that nothing
  is queued unrecorded.
- **Breaks API:** no.

### Documentation

- **Applies to:** `PersistentQueue`
- **Problem:** the walkthrough does not cover it, and no example shows how to shut it
  down.
- **Idea:** add it to the walkthrough, and show Ctrl+C with `signal.NotifyContext`,
  explaining when to use `Shutdown` or `DrainAndShutdown`.
- **Breaks API:** no.

## Later

### Skipping an item

- **Applies to:** `PersistentQueue`
- **Problem:** a worker which finds that an item is not its own can only return `nil`,
  which calls `CommitSuccess`.
- **Idea:** a `garden.ErrSkip` result which finishes the item without any commit.
- **Breaks API:** no.

### Visible hook failures

- **Applies to:** `PersistentQueue`
- **Problem:** without `OnHookError`, a failed commit goes unnoticed and
  `DrainAndShutdown` returns `nil`.
- **Idea:** make `DrainAndShutdown` return an error if any commit failed.
- **Breaks API:** no. Behaviour changes: it may return an error where it returned `nil`.

### Counters

- **Applies to:** both queues
- **Problem:** queue size, busy workers and retries have to be counted by the caller.
- **Idea:** a `Stats()` method returning a snapshot.
- **Breaks API:** no.

### Queue size limit

- **Applies to:** both queues
- **Problem:** the buffer grows without bound if items arrive faster than they are
  processed, and there is no back pressure.
- **Idea:** an opt-in limit, with new items refused with `ErrQueueFull` once it is
  reached. Retries are not refused.
- **Breaks API:** no.

### Batch push

- **Applies to:** `PersistentQueue`
- **Problem:** `Push` calls `CommitPending` once per item, so a batch cannot be saved in
  one transaction.
- **Idea:** `PushBatch` with an optional hook which receives the whole batch. Today this
  can be done by inserting the items yourself and calling `Restore`.
- **Breaks API:** no.

## Open, needs design

### Context in the worker

- **Applies to:** both queues
- **Problem:** `func(T) error` cannot be told to stop.
- **Idea:** pass a `context.Context` to the worker. When it gets cancelled has to be
  decided, since running items currently finish on shutdown.
- **Breaks API:** yes if the worker signature changes, no with separate constructors.

### Transaction between worker and hooks

- **Applies to:** `PersistentQueue`
- **Problem:** the worker and `CommitSuccess` share only the item, so an open transaction
  has to travel inside it.
- **Idea:** a value or context for each attempt, passed from the worker to the hooks.
- **Breaks API:** probably, depending on the design.

## Out of scope

garden stays small and free of dependencies, so these are not planned:

- coordination between instances;
- built-in storage;
- acting as a message broker.
