# Feedback on garden v0.1.0

Found while building garden-send, using only the public API. Items marked
**(verified)** were reproduced with a small program; the others come from reading the
code or from writing this tool.

## Bugs

1. _Fixed on `fix/v0.1.1-bugs`._ **(verified) `count = 0` is accepted and the queue never runs anything.**
   `DrainAndShutdown` only returns when its context expires. A negative count panics in
   `Serve` with `makechan: size out of range`. `NewPersistentQueue` could return an
   error.
2. _Fixed on `fix/v0.1.1-bugs`._ **(verified) `WithRateLimit(0, time.Second)` and `WithRateLimit(1, 0)` disable the
   limit** instead of failing. A zero coming from a config file turns into unlimited
   sending, which is the dangerous direction.
3. _Fixed on `fix/v0.1.1-bugs`._ **(verified) The rate limit allows about twice the rate in the first window.** With
   `WithRateLimit(10, time.Second)`, 19 items started in the first second, because the
   bucket starts full and refills meanwhile. The README says no more than `items` jobs
   start within each interval. The burst repeats after every restart, which matters for
   SMTP providers.
4. _Fixed on `fix/v0.1.1-bugs`._ **(verified) `DrainAndShutdown` may return before running items finish.** If the
   `Serve` context is cancelled before the drain starts, it returns `ErrQueueClosed`
   immediately. A program which exits then cuts a send in half. The fix on the caller's
   side is to call `Shutdown` afterwards, which is easy to miss. The documentation of
   `DrainAndShutdown` should say so, or it should wait.

## Missing

5. **The worker cannot receive a `context.Context`.** `func(T) error` cannot be told to
   stop, so each user has to invent timeouts for the worker.
6. **No hook or information between retries.** The worker does not know the attempt
   number, and no hook runs after a failed attempt. To keep `retries` and `last_error`
   up to date, the worker writes them itself.
7. **`CommitSuccess` gets no retry count**, while `CommitFailed` does.
8. **Retries cannot be restored.** `Restore` takes only items, so a restart grants a
   full set of retries again.
9. **No way to give up without retrying.** A permanent SMTP error (5xx) is retried like
   a temporary one. An error wrapper such as `garden.Permanent(err)` would solve it.
10. **No way to say "not mine, skip".** With row locking, the worker may find that
    another process has the item. Returning `nil` calls `CommitSuccess`, so the item has
    to carry a flag which the hook checks.
11. **(verified) Hook failures are invisible without `OnHookError`.** It is optional,
    nothing is logged and `DrainAndShutdown` returns `nil` when `CommitSuccess` fails.
    Even with it, the caller has to count errors to know that the run was not clean.
12. **No batch push.** `Push` calls `CommitPending` once per item. For a campaign one
    transaction is better, so this tool inserts the rows itself and only uses `Restore`.
13. **No counters or progress.** Sent, failed and abandoned items have to be counted in
    the hooks.

## Awkward

14. **`CommitPending` is required even if `Push` is never called.** A queue fed only by
    `Restore` needs a dummy function.
15. **(verified) Backoff holds the worker.** With one worker and a 300 ms backoff, a
    healthy item behind a failing one waited for the whole first backoff. A few bad
    addresses can slow down the whole campaign. Scheduling the retry instead of sleeping would avoid it.
16. **A transaction cannot span the worker and `CommitSuccess` cleanly.** They share
    nothing but the item, so the open `pgx.Tx` travels inside it. The worker and the
    hooks returning or receiving a per-attempt value or context would help.
17. **Duplicates are the caller's problem.** `Restore` does not detect them. That is
    documented, but with several processes it requires claiming or locking rows, and
    there is no example of either.

## Documentation

18. _Addressed on `fix/v0.1.1-bugs`._ The "API" section of the README covers only `Queue`. `NewPersistentQueue`,
    `Restore` and the `PersistentQueue` versions of `Serve`, `Shutdown` and
    `DrainAndShutdown` are only in the code comments.
19. `docs/walkthrough.md` does not cover `PersistentQueue`, whose internals differ (for
    instance, the dispatch channel holds `count` items, not 100).
20. The `PersistentQueue` example has no shutdown, and it does not show how Ctrl+C,
    `Serve`, `DrainAndShutdown` and `Shutdown` fit together.

## What worked well

- `go get` and the generic API were straightforward, with no dependencies.
- Cancelling the `Serve` context is all that Ctrl+C needs: running items finish, hooks
  still get a live context and the rest stays pending.
- Separating `Restore` from `Push` made resuming simple, and leaving reads to the
  caller made row locking possible.
- Hooks running concurrently caused no trouble, and the race detector found nothing.

## Retest of `fix/v0.1.1-bugs` (c00903a)

Run with a `go.work` pointing at the local branch, before the v0.1.1 release. `go.mod`
still requires v0.1.0. `go vet` and `go test -race` pass, and ten more runs of the
kill, interrupt and concurrency tests had no failure (1 to 4 duplicates).

| Item | v0.1.0 | Branch |
|---|---|---|
| 1. `count` 0 or -1 | accepted | `NewPersistentQueue` returns an error, `NewQueue` panics |
| 2. `items` or `interval` not positive | accepted | `WithRateLimit` panics, on both queues |
| 3. starts in the first second at 10/s | 19 | 10 |
| 4. drain after `Serve` was cancelled | returns at once | waits for the running item, then `ErrQueueClosed` |

For item 4 the context of `DrainAndShutdown` still bounds the wait.

### Effect on garden-send

Nothing breaks. The flags are validated before garden sees them, so a zero is still an
error message and not a panic.

Without the initial burst, a campaign takes about one `-per` interval longer:

| Campaign | v0.1.0 | Branch |
|---|---|---|
| 100 recipients, default 10/s | 9.07s | 9.93s |
| 100 recipients, `-rate 100` | 0.18s | 1.02s |
| 10 recipients, `-rate 5 -per 10s` | 10.04s | 18.09s |

The last line shows where it is noticeable: with a long interval, such as a provider
quota of 100 per hour, the first messages are now spread over the whole interval. The
sustained rate is not noticeably lower, also with uneven latency.

The `Shutdown` call after `DrainAndShutdown` in `send.go` is redundant with the fix,
but harmless, and needed while `go.mod` requires v0.1.0.

### Remaining notes on the branch

- Above 100/s the bucket holds 10ms of tokens: at 1000/s, 1009 items started in the
  first second. The README FAQ still says no more than `items` jobs start within each
  `interval`.
- `WithRateLimit` panics, so values from a configuration file must be validated by the
  caller. The documentation says so.
- The other items above were not part of this retest.

## v0.1.1 released

garden-send now requires v0.1.1. Items 1 to 4 and 18 are fixed, and the README FAQ now
states the excess above 100/s. The `Shutdown` workaround of `send.go` was removed. Where
this file says that `go.mod` requires v0.1.0, it describes the retest before the release.

## Long-running use (`serve`, v0.1.1)

A queue kept running and fed in batches with `Restore` worked: batches arriving during a
run were accepted, and stopping and restarting lost nothing.

- **Item 15 is easy to see.** With 20% of the attempts failing, 16 workers and backoff
  starting at 500ms, one sample had 12 workers waiting in a backoff and none sending.
- **Item 13 matters more here.** Queue size, busy workers and retries had to be counted
  in the hooks, the worker and the backoff function. The number of items waiting can
  only be inferred.
- **The queue has no size limit.** Triggers faster than the rate make it grow. About
  1900 queued items were not a problem (25 MB of resident memory for the process), but
  there is no way to apply back pressure without counting outside the queue.
