# Roadmap

Most entries come from building [garden-send](https://github.com/dias-andre/garden-send),
a proof of concept using `PersistentQueue`. There are no dates, and the solutions below
are ideas, not final designs. While garden is at `v0.x`, a minor release may change the
API.

"Breaks API" means that existing code would stop compiling. Changes in behaviour are
pointed out separately.

## v0.2.1 (next patch)

### Recovering from a panic

- **Applies to:** both queues
- **Problem:** a panic in a worker is not recovered, so it takes down the whole process.
- **Idea:** recover it and turn it into an error, which follows the usual path of retries
  and then `OnDeadLetter` or `CommitFailed`.
- **Breaks API:** no. Behaviour changes: the process no longer crashes.

## v0.3.0 (priority)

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

### Timeout per item

- **Applies to:** both queues
- **Problem:** nothing limits how long one item runs, and the docs do not show how to do
  it.
- **Idea:** document the use of `context.WithTimeout` inside the worker, which already
  works.
- **Breaks API:** no.

### Delayed jobs

- **Applies to:** both queues
- **Problem:** an item cannot be scheduled to run at a later time.
- **Idea:** a push method which takes a delay, built on the retry scheduling planned for
  v0.3.0.
- **Breaks API:** no.

### Deduplication

- **Applies to:** both queues
- **Problem:** the same item can be queued twice, for example by calling `Restore` again.
- **Idea:** an opt-in function which returns the key of an item, refusing a key which is
  already queued or running.
- **Breaks API:** no.

## Open, needs design

### Transaction between worker and hooks

- **Applies to:** `PersistentQueue`
- **Problem:** the worker and `CommitSuccess` share only the item, so an open transaction
  has to travel inside it.
- **Idea:** a value or context for each attempt, passed from the worker to the hooks.
- **Breaks API:** probably, depending on the design.

### Results per item

- **Applies to:** both queues
- **Problem:** a worker returns only an error, so a result has to be sent out by the
  worker itself.
- **Idea:** none yet. It has to fit a queue whose `Push` does not wait for the item.
- **Breaks API:** probably, depending on the design.

## Out of scope

garden stays small and free of dependencies, so these are not planned:

- coordination between instances;
- built-in storage;
- acting as a message broker;
- a web dashboard;
- resizing the pool at runtime, or subpools.
