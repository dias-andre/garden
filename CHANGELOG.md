# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows
[Semantic Versioning](https://semver.org/). While garden is at `v0.x`, a minor release
may change the API.

## [Unreleased]

## [0.2.0] - 2026-12-31

### Added

- `Permanent` marks an error which must not be retried.
- `CommitPending` is now optional. Without it `Push` returns an error, and the queue is
  fed by `Restore`.
- Documentation of `PersistentQueue` in the walkthrough, and how to shut down on Ctrl+C.

### Changed

- `Queue` now runs on the same internal scheduler as `PersistentQueue`. The API and the
  behaviour are unchanged.
- **Breaking:** worker functions now receive a context:
  `func(context.Context, T) error` instead of `func(T) error`. This applies to
  `NewQueue`, `NewPersistentQueue` and `WorkerFn`. To upgrade, add the parameter:

  ```go
  // before
  func send(item Email) error

  // after
  func send(ctx context.Context, item Email) error
  ```

- When the deadline of `Shutdown` or `DrainAndShutdown` expires, the context of the
  running items is cancelled. An item which then returns an error is neither retried
  nor reported as failed.

## [0.1.1] - 2026-12-24

### Fixed

- `NewQueue` and `NewPersistentQueue` no longer accept a non-positive worker count, and
  `WithRateLimit` rejects a non-positive number of items or interval.
- Rate limited starts are spread over the interval instead of allowing a burst.
- Draining a closed queue waits for the running items.

## [0.1.0] - 2026-12-24

First release: `Queue` and `PersistentQueue`, with retries, backoff, rate limiting and
graceful shutdown.

[Unreleased]: https://github.com/dias-andre/garden/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/dias-andre/garden/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/dias-andre/garden/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/dias-andre/garden/releases/tag/v0.1.0
