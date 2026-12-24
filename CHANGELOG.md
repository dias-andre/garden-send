# Changelog

## [Unreleased]

### Added

- README section on load tests and FEEDBACK notes on long-running use.
- `serve` and Prometheus services in the compose file, and a processing dashboard
  with throughput, queue, workers, memory, CPU and GC.
- `serve` command: a long-running queue with `POST /campaigns` to trigger load test
  campaigns, an optional `-every` generator and Prometheus metrics on `/metrics`.
- `campaigns` table; recipients are now unique inside each campaign.

### Changed

- `serve` is in the `load` compose profile, so a plain `up` starts only the
  infrastructure.
- Upgraded to garden v0.1.1 and removed the `Shutdown` call which worked around
  its early return from `DrainAndShutdown`.

### Added

- README uses `docker compose` and describes the dashboard.
- Grafana in the compose file, with the PostgreSQL data source and a campaign
  dashboard provisioned. Mailpit accepts simulated failures (chaos mode).
- `metrics` command and the `delivery_attempts` table, with `created_at` and
  `finished_at` in `deliveries`. Older databases are migrated.
- Git ignores `go.work` and `go.work.sum`.
- README section with the history of the findings in garden.
- README and FEEDBACK with the findings about garden, including a retest of the
  fixes planned for garden v0.1.1.

- Integration tests for killed, interrupted and concurrent campaigns, retries
  and repeated imports.

- `import` command: loads recipients from a CSV file in a single statement,
  skipping repeated addresses.
- `send` command: sends the pending deliveries through `garden.PersistentQueue`,
  with rate limit, retries, exponential backoff and clean stop on Ctrl+C.
- Row locking with `SELECT ... FOR UPDATE SKIP LOCKED`, so concurrent `send`
  processes do not send the same delivery.
- Time limit for idle transactions, so abandoned row locks are released.
- Only local SMTP servers are accepted.
- Waits for a database which is still starting.
- `send` exits with an error if a result could not be saved.
- `status` command: delivery counts and the errors of failed deliveries.
- Dockerfile and Docker Compose file with the app, PostgreSQL and Mailpit.
