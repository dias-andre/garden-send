# garden-send

A small proof of concept for [garden](https://github.com/dias-andre/garden) v0.1.1:
it sends an e-mail campaign and uses `PersistentQueue` to keep the delivery state of
each recipient in PostgreSQL.

It **never sends real e-mail**. Only loopback SMTP servers and the `mailpit` service
of the compose file are accepted. Do not point it at a local mail server which relays
messages, as that cannot be detected.

## Running

Everything in containers, with Docker Compose:

```sh
docker compose --profile cli build
docker compose up -d
docker compose --profile cli run --rm app import /data/recipients.csv
docker compose --profile cli run --rm app send
docker compose --profile cli run --rm app status
```

`./examples` is mounted on `/data`. `up` starts only the infrastructure; the
long-running mode has its own profile, see [load tests](#load-tests). Addresses:

- <http://127.0.0.1:8025>: received messages (Mailpit)
- <http://127.0.0.1:3000>: dashboards (Grafana)
- <http://127.0.0.1:8080>: load test trigger and `/metrics` (`serve`)
- <http://127.0.0.1:9090>: Prometheus

Or with a local Go 1.27 and only the services in containers:

```sh
docker compose up -d
go run . import examples/recipients.csv
go run . send
go run . status
```

To stop everything, name both profiles:

```sh
docker compose --profile cli --profile load down
```

The database is kept; add `-v` to delete it too. A plain `down` may leave `serve`
running, and then `podman-compose` fails to remove the services and the network it uses.

## Load tests

`serve` stays up and waits for requests on <http://127.0.0.1:8080>. It is in the `load`
profile:

```sh
docker compose --profile cli build
docker compose --profile load up -d
```

Each request creates a campaign of made-up recipients:

```sh
curl -X POST 'http://127.0.0.1:8080/campaigns?size=1000'
curl -X POST 'http://127.0.0.1:8080/campaigns?size=1000&fail=0.2'
```

`fail` is the share of attempts which fail on purpose, before reaching the SMTP server.
To get random campaigns (size, subject and up to 20% failures) on their own:

```sh
SERVE_EVERY=1m docker compose --profile load up -d serve
docker compose --profile load up -d serve                  # back to requests only
```

`serve` sends 100 e-mails per second with 16 workers; `serve -h` lists the flags, which
in compose go in the `command` of the service. Stopping it leaves the unfinished
deliveries pending, and they are restored on the next start. `send` ignores them, and
`serve` ignores the imported ones. Mailpit keeps only the latest 500 messages.

## Dashboard

Grafana starts with the compose file, without login, and has two dashboards.

**garden-send processing** follows `serve` through Prometheus: e-mails and attempts per
second, retries, queue size, busy and backoff workers, send duration, memory, goroutines,
CPU and GC pauses. Memory is that of the whole process: goroutines share it, so there is
no figure per worker.

**garden-send campaign** (the home page) reads the database:
pending, sent and failed deliveries, progress, retries, attempts per second, send
duration, errors and the load test campaigns. It refreshes every 5 seconds and shows the last 15 minutes, so
widen the time range to see an older campaign. The "Rate limit" box only draws the
reference line: set it to the `-rate` you used. The panels show errors until the first
`import` or `send` creates the tables.

Five recipients make a dull chart. To see something, send more of them and let Mailpit
reject some with a temporary error:

```sh
{ echo email; for i in $(seq 1 2000); do echo "user$i@example.com"; done; } > examples/load.csv
curl -X PUT http://127.0.0.1:8025/api/v1/chaos -d '{"Recipient":{"ErrorCode":451,"Probability":25}}'
docker compose --profile cli run --rm app import /data/load.csv
docker compose --profile cli run --rm app send -rate 20 -retries 2
```

Set `Probability` back to 0 afterwards. The ports are bound to `127.0.0.1` and the
passwords are fixed: this setup is for local use only.

## Commands

- `import <file.csv>`: adds recipients as pending. Addresses come from the `email`
  column, or from the first column if there is no header. One invalid address rejects
  the whole file. Repeated addresses are skipped, ignoring case.
- `send`: sends the pending deliveries. `send -h` lists the flags for the message,
  workers, rate limit, retries, backoff and timeout.
- `status`: counts by status and the errors of the failed deliveries.
- `serve`: stays up with a running queue and sends load test campaigns. See
  [Load tests](#load-tests).
- `metrics`: exports a JSON summary (counts, retries, send duration, most common
  errors). With `-format csv`, one line per attempt.

`DATABASE_URL` selects the database and `SMTP_ADDR` (or `-smtp` in `send` and `serve`) the server.

## Delivery state

Load test campaigns are rows of `campaigns`, and a recipient is unique inside its
campaign. The `deliveries` table has an id, the recipient, a status (`pending`, `sent`,
`failed`), the number of retries and the last error.
It also has `created_at` and `finished_at`. Each SMTP attempt is a row of
`delivery_attempts`, with its start, duration and error, written in the same transaction
as the attempt. An attempt cut short by a crash is therefore not recorded, so the
metrics cannot show duplicates.

Each attempt opens a transaction, locks the row with
`SELECT ... FOR UPDATE SKIP LOCKED` and keeps the lock while sending. The success is
committed in the same transaction. So:

- two `send` processes on the same database do not send the same delivery;
- if a process dies, PostgreSQL releases its locks and the rows are still pending.

Delivery is still **at least once**: a process which dies after the server accepted a
message and before the commit sends it again. Such a repetition has the same
`Message-ID` and `X-Delivery-ID`.

Ctrl+C (or `SIGTERM`) finishes the running attempts and leaves the rest pending. A
second one kills the process.

## Limitations

- `import` and `send` handle one campaign per database. To start over:
  `docker compose --profile cli --profile load down -v`.
- `send` does not store the message: pass the same `-subject` and `-body-file` when resuming.
- Retries are counted from zero again after a restart; the `retries` column
  accumulates all runs, but not an attempt cut short by a crash.
- Failed deliveries are not sent again.
- A delivery locked by another process is skipped. Run `send` again if that process
  did not finish it.

## Tests

The tests need the PostgreSQL of the compose file (or `TEST_DATABASE_URL`). Each one
uses its own schema and an SMTP server inside the test.

```sh
docker compose up -d postgres
go test -race -v ./...
```

`TestKilledCampaignResumes` kills a campaign of 100 recipients with `SIGKILL`, resumes
it, checks that everyone got the message and logs how many got it twice. With 4
workers, 45 runs gave between 1 and 4 duplicates and nobody was left out.

## History of the findings in garden

garden-send exists to try garden as a real user would. This is what happened so far.

### 1. Built on v0.1.0 (2026-12-24)

Writing the tool with only the public API produced the 20 notes in
[FEEDBACK.md](FEEDBACK.md): bugs, missing features, awkward spots and gaps in the
documentation. The four bugs were reproduced with small programs:

| # | Problem in v0.1.0 | Consequence |
|---|---|---|
| 1 | A worker count of 0 or less was accepted | Nothing ran, or `Serve` panicked |
| 2 | A rate limit of 0 was accepted | The limit was silently disabled |
| 3 | The rate limiter started with a full bucket | 19 starts in the first second at 10/s |
| 4 | `DrainAndShutdown` returned at once if `Serve` had been cancelled | A running send could be cut off on exit |

On v0.1.0, garden-send worked around 1, 2 and 4: it validated its flags and called
`Shutdown` after the drain. Testing also showed two problems in garden-send itself, both fixed: `send`
exited with success when a result could not be saved, and it failed to start while
PostgreSQL was still coming up.

### 2. Retest of the fixes (`fix/v0.1.1-bugs`, c00903a)

The fixes were tried through a `go.work` before the v0.1.1 release:

| # | Result on the branch |
|---|---|
| 1 | `NewPersistentQueue` returns an error and `NewQueue` panics |
| 2 | `WithRateLimit` panics |
| 3 | 10 starts in the first second at 10/s |
| 4 | It waits for the running items, then returns `ErrQueueClosed` |

The `PersistentQueue` API, missing from the garden README (note 18), was added too.

Nothing broke in garden-send. Without the initial burst a campaign takes about one
`-per` interval longer: 100 recipients at 10/s went from 9.07s to 9.93s.

### 3. Moved to v0.1.1

garden v0.1.1 was released with the fixes and a FAQ which states the small excess of the
limiter above 100/s. garden-send now requires it. The `Shutdown` workaround is gone; the
flag validation stays, so that an invalid value is an error message and not a panic.

### Still open

Notes 5 to 17, 19 and 20 of [FEEDBACK.md](FEEDBACK.md).
