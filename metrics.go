package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// summary is the JSON export. Durations and times are null before any attempt.
type summary struct {
	Deliveries struct {
		Total   int `json:"total"`
		Pending int `json:"pending"`
		Sent    int `json:"sent"`
		Failed  int `json:"failed"`
		Retries int `json:"retries"`
	} `json:"deliveries"`
	Attempts struct {
		Total          int        `json:"total"`
		Failed         int        `json:"failed"`
		AverageMS      *float64   `json:"average_ms"`
		P95MS          *float64   `json:"p95_ms"`
		FirstStartedAt *time.Time `json:"first_started_at"`
		LastStartedAt  *time.Time `json:"last_started_at"`
	} `json:"attempts"`
	Errors []errorCount `json:"errors"`
}

type errorCount struct {
	Error string `json:"error"`
	Count int    `json:"count"`
}

func loadSummary(ctx context.Context, pool *pgxpool.Pool) (summary, error) {
	var s summary
	// one snapshot, so the numbers agree with each other during a send
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return s, err
	}
	defer tx.Rollback(ctx)

	d := &s.Deliveries
	err = tx.QueryRow(ctx, `
		SELECT count(*),
		       count(*) FILTER (WHERE status = 'pending'),
		       count(*) FILTER (WHERE status = 'sent'),
		       count(*) FILTER (WHERE status = 'failed'),
		       coalesce(sum(retries), 0)
		FROM deliveries`).Scan(&d.Total, &d.Pending, &d.Sent, &d.Failed, &d.Retries)
	if err != nil {
		return s, fmt.Errorf("count deliveries: %w", err)
	}

	a := &s.Attempts
	err = tx.QueryRow(ctx, `
		SELECT count(*),
		       count(error),
		       avg(duration_ms),
		       percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms),
		       min(started_at),
		       max(started_at)
		FROM delivery_attempts`).Scan(&a.Total, &a.Failed, &a.AverageMS, &a.P95MS, &a.FirstStartedAt, &a.LastStartedAt)
	if err != nil {
		return s, fmt.Errorf("summarize attempts: %w", err)
	}

	rows, err := tx.Query(ctx, `
		SELECT error, count(*) FROM delivery_attempts
		WHERE error IS NOT NULL
		GROUP BY error ORDER BY count(*) DESC, error LIMIT 10`)
	if err != nil {
		return s, fmt.Errorf("count errors: %w", err)
	}
	s.Errors, err = pgx.CollectRows(rows, pgx.RowToStructByPos[errorCount])
	if err != nil {
		return s, fmt.Errorf("count errors: %w", err)
	}
	return s, nil
}

// writeAttempts exports one CSV line per attempt.
func writeAttempts(ctx context.Context, pool *pgxpool.Pool, out io.Writer) error {
	rows, err := pool.Query(ctx, `
		SELECT a.delivery_id, d.recipient, a.started_at, a.duration_ms, coalesce(a.error, '')
		FROM delivery_attempts a JOIN deliveries d ON d.id = a.delivery_id
		ORDER BY a.started_at, a.id`)
	if err != nil {
		return fmt.Errorf("list attempts: %w", err)
	}

	w := csv.NewWriter(out)
	w.Write([]string{"delivery_id", "recipient", "started_at", "duration_ms", "error"})
	var (
		id               int64
		recipient, cause string
		started          time.Time
		ms               float64
	)
	_, err = pgx.ForEachRow(rows, []any{&id, &recipient, &started, &ms, &cause}, func() error {
		return w.Write([]string{
			strconv.FormatInt(id, 10), recipient, started.UTC().Format(time.RFC3339Nano),
			strconv.FormatFloat(ms, 'f', 3, 64), cause,
		})
	})
	if err != nil {
		return fmt.Errorf("list attempts: %w", err)
	}
	w.Flush()
	return w.Error()
}

func runMetrics(ctx context.Context, databaseURL string, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("metrics", flag.ContinueOnError)
	format := flags.String("format", "json", "json for a summary, csv for one line per attempt")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if *format != "json" && *format != "csv" {
		return fmt.Errorf("unknown format %q: use json or csv", *format)
	}

	pool, err := openStore(ctx, databaseURL, 1, 0)
	if err != nil {
		return err
	}
	defer pool.Close()

	if *format == "csv" {
		return writeAttempts(ctx, pool, out)
	}
	s, err := loadSummary(ctx, pool)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(s)
}
