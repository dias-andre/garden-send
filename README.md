# garden-send

A small proof of concept for [garden](https://github.com/dias-andre/garden) v0.1.0:
it sends an e-mail campaign and uses `PersistentQueue` to keep the delivery state of
each recipient in PostgreSQL.

It **never sends real e-mail**. Only loopback SMTP servers and the `mailpit` service
of the compose file are accepted. Do not point it at a local mail server which relays
messages, as that cannot be detected.

## Running

Everything in containers (`docker compose` or `podman-compose`):

```sh
podman-compose --profile cli build
podman-compose up -d
podman-compose --profile cli run --rm app import /data/recipients.csv
podman-compose --profile cli run --rm app send
podman-compose --profile cli run --rm app status
```

`./examples` is mounted on `/data`. The messages can be read at
<http://127.0.0.1:8025>.

Or with a local Go 1.27 and only the services in containers:

```sh
podman-compose up -d
go run . import examples/recipients.csv
go run . send
go run . status
```

## Commands

- `import <file.csv>`: adds recipients as pending. Addresses come from the `email`
  column, or from the first column if there is no header. One invalid address rejects
  the whole file. Repeated addresses are skipped, ignoring case.
- `send`: sends the pending deliveries. `send -h` lists the flags for the message,
  workers, rate limit, retries, backoff and timeout.
- `status`: counts by status and the errors of the failed deliveries.

`DATABASE_URL` selects the database and `SMTP_ADDR` (or `send -smtp`) the server.

## Delivery state

The `deliveries` table has an id, the recipient, a status (`pending`, `sent`,
`failed`), the number of retries and the last error.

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

- One campaign per database. To start over: `podman-compose down -v`.
- The message is not stored: pass the same `-subject` and `-body-file` when resuming.
- Retries are counted from zero again after a restart; the `retries` column
  accumulates all runs, but not an attempt cut short by a crash.
- Failed deliveries are not sent again.
- A delivery locked by another process is skipped. Run `send` again if that process
  did not finish it.

## Tests

The tests need the PostgreSQL of the compose file (or `TEST_DATABASE_URL`). Each one
uses its own schema and an SMTP server inside the test.

```sh
podman-compose up -d postgres
go test -race -v ./...
```

`TestKilledCampaignResumes` kills a campaign of 100 recipients with `SIGKILL`, resumes
it, checks that everyone got the message and logs how many got it twice. With 4
workers, 45 runs gave between 1 and 4 duplicates and nobody was left out.

See [FEEDBACK.md](FEEDBACK.md) for what was found while using garden.
