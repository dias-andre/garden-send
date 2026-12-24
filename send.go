package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/dias-andre/garden"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// dbTimeout bounds each database step, as the hooks and the worker receive no
// context which is cancelled on shutdown.
const dbTimeout = 10 * time.Second

// delivery is the item of the queue. A queue runs one attempt of an item at a
// time, so its fields need no lock.
type delivery struct {
	ID        int64
	Recipient string

	// message and failRate come from the campaign of serve. Without a message
	// the one of the send flags is used.
	message  *message
	failRate float64

	// tx holds the row lock from a successful send until CommitSuccess.
	tx pgx.Tx
	// started and took describe that send, to be recorded with the success.
	started time.Time
	took    time.Duration
}

// recordAttempt stores one SMTP attempt for the metrics. It is part of the
// transaction of the attempt, so it is lost with it if the process dies.
func recordAttempt(ctx context.Context, tx pgx.Tx, id int64, started time.Time, took time.Duration, sendErr error) error {
	var message *string
	if sendErr != nil {
		text := sendErr.Error()
		message = &text
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO delivery_attempts (delivery_id, started_at, duration_ms, error)
		VALUES ($1, $2, $3, $4)`, id, started, float64(took.Microseconds())/1000, message)
	return err
}

type sendConfig struct {
	smtpAddress string
	message     message
	timeout     time.Duration

	workers int
	retries int
	backoff time.Duration
	rate    int
	per     time.Duration
}

func (c sendConfig) validate() error {
	// garden panics on some of these values: report them as errors instead
	switch {
	case c.workers < 1:
		return errors.New("workers must be at least 1")
	case c.retries < 0:
		return errors.New("retries cannot be negative")
	case c.rate < 1 || c.per <= 0:
		return errors.New("rate and per must be positive")
	case c.timeout <= 0:
		return errors.New("timeout must be positive")
	}
	return nil
}

type campaign struct {
	sendConfig
	pool *pgxpool.Pool

	sent, skipped, failed, unsaved atomic.Int64
}

// deliver runs one attempt. It locks the row for the whole attempt, so another
// process cannot send the same delivery meanwhile. The lock belongs to the
// transaction: if this process dies, PostgreSQL releases it and the delivery is
// still pending.
func (c *campaign) deliver(d *delivery) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout+2*dbTimeout)
	defer cancel()

	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() {
		// after a successful send CommitSuccess owns the transaction
		if d.tx == nil {
			_ = tx.Rollback(context.Background())
		}
	}()

	var id int64
	err = tx.QueryRow(ctx, `
		SELECT id FROM deliveries
		WHERE id = $1 AND status = 'pending'
		FOR UPDATE SKIP LOCKED`, d.ID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		// another process is sending it or already finished it
		c.skipped.Add(1)
		return nil
	}
	if err != nil {
		return fmt.Errorf("lock delivery: %w", err)
	}

	busyWorkers.Inc()
	defer busyWorkers.Dec()
	started := time.Now()
	sendErr := c.send(ctx, d)
	took := time.Since(started)
	observeAttempt(took, sendErr)
	if sendErr != nil {
		// recorded here because garden has no hook between retries
		if _, err := tx.Exec(ctx, `
			UPDATE deliveries
			SET retries = retries + (last_error IS NOT NULL)::int, last_error = $2
			WHERE id = $1`, d.ID, sendErr.Error()); err != nil {
			return errors.Join(sendErr, fmt.Errorf("record error: %w", err))
		}
		if err := recordAttempt(ctx, tx, d.ID, started, took, sendErr); err != nil {
			return errors.Join(sendErr, fmt.Errorf("record attempt: %w", err))
		}
		if err := tx.Commit(ctx); err != nil {
			return errors.Join(sendErr, fmt.Errorf("record error: %w", err))
		}
		log.Printf("delivery #%d to %s: %v", d.ID, d.Recipient, sendErr)
		return sendErr
	}

	// recorded by CommitSuccess: an error here would send the message again
	d.tx, d.started, d.took = tx, started, took
	return nil
}

func (c *campaign) send(ctx context.Context, d *delivery) error {
	if d.failRate > 0 && rand.Float64() < d.failRate {
		return errors.New("simulated failure")
	}
	m := c.message
	if d.message != nil {
		m = *d.message
	}
	data, err := m.render(d.ID, d.Recipient)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return sendMail(ctx, c.smtpAddress, m.from.Address, d.Recipient, data)
}

func (c *campaign) commitSuccess(ctx context.Context, d *delivery) error {
	if d.tx == nil {
		return nil // skipped: the worker has no way to tell garden
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	tx := d.tx
	d.tx = nil
	defer tx.Rollback(context.Background()) // no-op after the commit

	if err := recordAttempt(ctx, tx, d.ID, d.started, d.took, nil); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE deliveries
		SET status = 'sent', finished_at = clock_timestamp(), retries = retries + (last_error IS NOT NULL)::int
		WHERE id = $1`, d.ID); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.sent.Add(1)
	deliveriesTotal.WithLabelValues("sent").Inc()
	return nil
}

func (c *campaign) commitFailed(ctx context.Context, d *delivery, cause error, _ int) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	// the retries column is kept by the worker, which also counts earlier runs
	tag, err := c.pool.Exec(ctx, `
		UPDATE deliveries SET status = 'failed', last_error = $2, finished_at = clock_timestamp()
		WHERE id = $1 AND status = 'pending'`, d.ID, cause.Error())
	if err != nil {
		return err
	}
	c.failed.Add(tag.RowsAffected())
	deliveriesTotal.WithLabelValues("failed").Add(float64(tag.RowsAffected()))
	return nil
}

// loadPending reads the imported deliveries; those of serve are left to it. It reads without locking: each attempt locks its own row.
func loadPending(ctx context.Context, pool *pgxpool.Pool) ([]*delivery, error) {
	rows, err := pool.Query(ctx, `
		SELECT id, recipient FROM deliveries
		WHERE status = 'pending' AND campaign_id IS NULL ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("load pending: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*delivery, error) {
		d := &delivery{}
		return d, row.Scan(&d.ID, &d.Recipient)
	})
}

// newQueue builds the queue of send and serve with the configured limits.
func (c *campaign) newQueue(worker func(*delivery) error, hooks garden.PersistentHooks[*delivery]) (*garden.PersistentQueue[*delivery], error) {
	// required by garden, but only Push calls it: the rows are inserted before
	hooks.CommitPending = func(context.Context, *delivery) error {
		return errors.New("deliveries are inserted before they reach the queue, not by Push")
	}
	hooks.OnHookError = func(_ context.Context, d *delivery, err error) {
		c.unsaved.Add(1)
		log.Printf("delivery #%d to %s: could not save the result: %v", d.ID, d.Recipient, err)
	}
	queue, err := garden.NewPersistentQueue(worker, c.workers, hooks)
	if err != nil {
		return nil, err
	}
	return queue.WithRetries(c.retries).
		WithBackoff(observeBackoff(exponential(c.backoff))).
		WithRateLimit(c.rate, c.per), nil
}

// run sends the pending deliveries. Cancelling ctx stops it cleanly: running
// attempts finish and the others stay pending.
func (c *campaign) run(ctx context.Context) error {
	pending, err := loadPending(ctx, c.pool)
	if err != nil {
		return err
	}
	log.Printf("sending %d pending deliveries", len(pending))

	queue, err := c.newQueue(c.deliver, garden.PersistentHooks[*delivery]{
		CommitSuccess: c.commitSuccess,
		CommitFailed:  c.commitFailed,
	})
	if err != nil {
		return err
	}

	if err := queue.Restore(pending...); err != nil {
		return fmt.Errorf("restore: %w", err)
	}
	queue.Serve(ctx)

	// Draining has its own context: ctx already stops the queue through Serve.
	// ErrQueueClosed means ctx stopped the queue; the running attempts are done
	err = queue.DrainAndShutdown(context.Background())
	if errors.Is(err, garden.ErrQueueClosed) {
		return nil
	}
	return err
}

// exponential doubles base on each retry, up to 30 times base.
func exponential(base time.Duration) func(int) time.Duration {
	return func(retry int) time.Duration {
		return min(base<<min(retry-1, 5), 30*base)
	}
}
