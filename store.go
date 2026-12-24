package main

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The advisory lock serializes concurrent processes creating the schema, which
// CREATE ... IF NOT EXISTS alone does not.
const schema = `
SELECT pg_advisory_xact_lock(hashtext('garden-send schema'));

CREATE TABLE IF NOT EXISTS deliveries (
	id         BIGINT  GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	recipient  TEXT    NOT NULL,
	status     TEXT    NOT NULL DEFAULT 'pending'
	           CHECK (status IN ('pending', 'sent', 'failed')),
	retries    INTEGER NOT NULL DEFAULT 0,
	last_error TEXT
);

-- Added for the metrics. It only runs once, as ALTER TABLE locks the whole table
-- even when there is nothing to add, which would stall a running send.
DO $$
BEGIN
	IF to_regclass('delivery_attempts') IS NULL THEN
		-- rows which already existed get the time of this migration
		ALTER TABLE deliveries
			ADD COLUMN IF NOT EXISTS created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
			ADD COLUMN IF NOT EXISTS finished_at TIMESTAMPTZ;

		CREATE TABLE delivery_attempts (
			id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			delivery_id BIGINT NOT NULL REFERENCES deliveries (id) ON DELETE CASCADE,
			started_at  TIMESTAMPTZ NOT NULL,
			duration_ms DOUBLE PRECISION NOT NULL,
			error       TEXT
		);
		CREATE INDEX ON delivery_attempts (started_at);
	END IF;

	-- Campaigns created by serve. The imported one has no campaign_id.
	IF to_regclass('campaigns') IS NULL THEN
		CREATE TABLE campaigns (
			id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			subject    TEXT NOT NULL,
			body       TEXT NOT NULL,
			fail_rate  DOUBLE PRECISION NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		);
		ALTER TABLE deliveries
			ADD COLUMN IF NOT EXISTS campaign_id BIGINT REFERENCES campaigns (id);
		DROP INDEX IF EXISTS deliveries_recipient_key;
		CREATE UNIQUE INDEX deliveries_campaign_recipient_key
			ON deliveries (coalesce(campaign_id, 0), lower(recipient));
		CREATE INDEX ON deliveries (campaign_id);
	END IF;
END $$;
`

// openStore connects to the database and creates the schema if needed.
//
// idleLimit bounds how long a transaction may sit idle, so the row locks of a
// sender which vanished without closing its connection are eventually released.
func openStore(ctx context.Context, url string, maxConns int, idleLimit time.Duration) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	config.MaxConns = int32(maxConns)
	if idleLimit > 0 {
		config.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] =
			strconv.FormatInt(idleLimit.Milliseconds(), 10)
	}

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	if err := waitForDatabase(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to database: %w", err)
	}
	// without arguments the statements run in a single implicit transaction
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("create schema: %w", err)
	}
	return pool, nil
}

// waitForDatabase retries for a while, as a database which has just been started
// refuses connections and not every compose tool waits for its health check.
func waitForDatabase(ctx context.Context, pool *pgxpool.Pool) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		err := pool.Ping(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// insertRecipients adds the recipients as pending deliveries in one statement,
// so either all of them are imported or none. It returns how many were new.
func insertRecipients(ctx context.Context, pool *pgxpool.Pool, recipients []string) (int64, error) {
	tag, err := pool.Exec(ctx, `
		INSERT INTO deliveries (recipient)
		SELECT r FROM unnest($1::text[]) WITH ORDINALITY AS t(r, n) ORDER BY n
		ON CONFLICT DO NOTHING`, recipients)
	if err != nil {
		return 0, fmt.Errorf("insert recipients: %w", err)
	}
	return tag.RowsAffected(), nil
}

type statusReport struct {
	Pending, Sent, Failed int
	Failures              []failure
}

type failure struct {
	ID        int64
	Recipient string
	Retries   int
	LastError string
}

func loadStatus(ctx context.Context, pool *pgxpool.Pool) (statusReport, error) {
	var report statusReport
	// one snapshot for both queries, so the counts match the list
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return report, err
	}
	defer tx.Rollback(ctx)

	err = tx.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'pending'),
		       count(*) FILTER (WHERE status = 'sent'),
		       count(*) FILTER (WHERE status = 'failed')
		FROM deliveries`).Scan(&report.Pending, &report.Sent, &report.Failed)
	if err != nil {
		return report, fmt.Errorf("count deliveries: %w", err)
	}

	rows, err := tx.Query(ctx, `
		SELECT id, recipient, retries, coalesce(last_error, '') AS last_error
		FROM deliveries WHERE status = 'failed' ORDER BY id`)
	if err != nil {
		return report, fmt.Errorf("list failures: %w", err)
	}
	report.Failures, err = pgx.CollectRows(rows, pgx.RowToStructByPos[failure])
	if err != nil {
		return report, fmt.Errorf("list failures: %w", err)
	}
	return report, nil
}
