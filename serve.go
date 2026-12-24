package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/dias-andre/garden"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const maxCampaignSize = 100_000

var subjects = []string{"Weekly news", "Your invoice", "Spring offers", "Release notes", "Event invitation"}

// server keeps one queue running and feeds it with campaigns.
type server struct {
	*campaign
	queue *garden.PersistentQueue[*delivery]
}

// createCampaign stores a campaign of made-up recipients and queues it. The rows
// are committed first: if the queue is stopping they are restored on restart.
func (s *server) createCampaign(ctx context.Context, subject string, size int, failRate float64) (int64, error) {
	body := "This is a load test campaign.\n"
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(context.Background())

	var id int64
	err = tx.QueryRow(ctx, `
		INSERT INTO campaigns (subject, body, fail_rate) VALUES ($1, $2, $3)
		RETURNING id`, subject, body, failRate).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("create campaign: %w", err)
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO deliveries (campaign_id, recipient)
		SELECT $1, format('load-%s-%s@example.com', $1::bigint, n) FROM generate_series(1, $2::int) AS n
		RETURNING id, recipient`, id, size)
	if err != nil {
		return 0, fmt.Errorf("create deliveries: %w", err)
	}
	m := &message{from: s.message.from, subject: subject, body: body}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*delivery, error) {
		d := &delivery{message: m, failRate: failRate}
		return d, row.Scan(&d.ID, &d.Recipient)
	})
	if err != nil {
		return 0, fmt.Errorf("create deliveries: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("create campaign: %w", err)
	}
	log.Printf("campaign #%d: %d recipients, %.0f%% simulated failures", id, size, failRate*100)
	return id, s.enqueue(items)
}

func (s *server) enqueue(items []*delivery) error {
	// counted first, so a fast worker cannot make the gauge negative
	queueItems.Add(float64(len(items)))
	if err := s.queue.Restore(items...); err != nil {
		queueItems.Sub(float64(len(items)))
		return fmt.Errorf("queue: %w", err)
	}
	return nil
}

// restorePending queues what a previous serve left behind.
func (s *server) restorePending(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `
		SELECT d.id, d.recipient, c.id, c.subject, c.body, c.fail_rate
		FROM deliveries d JOIN campaigns c ON c.id = d.campaign_id
		WHERE d.status = 'pending' ORDER BY d.id`)
	if err != nil {
		return fmt.Errorf("load pending: %w", err)
	}
	messages := map[int64]*message{}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*delivery, error) {
		d := &delivery{}
		var id int64
		m := message{from: s.message.from}
		if err := row.Scan(&d.ID, &d.Recipient, &id, &m.subject, &m.body, &d.failRate); err != nil {
			return nil, err
		}
		if messages[id] == nil {
			messages[id] = &m
		}
		d.message = messages[id]
		return d, nil
	})
	if err != nil {
		return fmt.Errorf("load pending: %w", err)
	}
	log.Printf("restoring %d pending deliveries", len(items))
	return s.enqueue(items)
}

// handleCreate answers POST /campaigns?size=1000&fail=0.1.
func (s *server) handleCreate(w http.ResponseWriter, r *http.Request) {
	size, failRate := 1000, 0.0
	var err error
	if v := r.URL.Query().Get("size"); v != "" {
		if size, err = strconv.Atoi(v); err != nil || size < 1 || size > maxCampaignSize {
			http.Error(w, fmt.Sprintf("size must be between 1 and %d", maxCampaignSize), http.StatusBadRequest)
			return
		}
	}
	if v := r.URL.Query().Get("fail"); v != "" {
		// written this way to also refuse NaN
		if failRate, err = strconv.ParseFloat(v, 64); err != nil || !(failRate >= 0 && failRate <= 1) {
			http.Error(w, "fail must be between 0 and 1", http.StatusBadRequest)
			return
		}
	}
	id, err := s.createCampaign(r.Context(), subjects[rand.IntN(len(subjects))], size, failRate)
	if err != nil {
		log.Printf("create campaign: %v", err)
		http.Error(w, "could not create the campaign", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]any{"campaign": id, "size": size, "fail": failRate})
}

// generate creates a random campaign on each tick until ctx is done.
func (s *server) generate(ctx context.Context, every time.Duration, maxSize int) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		size := 1 + rand.IntN(maxSize)
		failRate := rand.Float64() * 0.2
		if _, err := s.createCampaign(ctx, subjects[rand.IntN(len(subjects))], size, failRate); err != nil && ctx.Err() == nil {
			log.Printf("create campaign: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func runServe(ctx context.Context, databaseURL string, args []string) error {
	var config sendConfig
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	resolve := deliveryFlags(flags, &config, 16, 100)
	listen := flags.String("listen", "127.0.0.1:8080", "address of the trigger and of /metrics")
	every := flags.Duration("every", 0, "create a random campaign at this interval (0: only on request)")
	maxSize := flags.Int("max-size", 1000, "largest random campaign")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *every < 0 || *maxSize < 1 || *maxSize > maxCampaignSize {
		return fmt.Errorf("every cannot be negative and max-size must be between 1 and %d", maxCampaignSize)
	}

	ctx, stop := signalContext(ctx)
	defer stop()
	if err := resolve(ctx); err != nil {
		return err
	}

	pool, err := openStore(ctx, databaseURL, config.workers+4, config.timeout+2*dbTimeout)
	if err != nil {
		return err
	}
	defer pool.Close()

	s := &server{campaign: &campaign{sendConfig: config, pool: pool}}
	s.queue, err = s.newQueue(s.deliver, garden.PersistentHooks[*delivery]{
		// the gauge drops when garden is done with an item, saved or not
		CommitSuccess: func(ctx context.Context, d *delivery) error {
			defer queueItems.Dec()
			return s.commitSuccess(ctx, d)
		},
		CommitFailed: func(ctx context.Context, d *delivery, cause error, retries int) error {
			defer queueItems.Dec()
			return s.commitFailed(ctx, d, cause, retries)
		},
	})
	if err != nil {
		return err
	}
	workerCount.Set(float64(config.workers))

	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /campaigns", s.handleCreate)
	mux.Handle("GET /metrics", promhttp.Handler())
	web := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	// before any request, so that a new campaign is not restored a second time
	if err := s.restorePending(ctx); err != nil {
		listener.Close()
		return err
	}
	s.queue.Serve(ctx)

	served := make(chan error, 1)
	go func() { served <- web.Serve(listener) }()
	log.Printf("listening on %s", listener.Addr())
	if *every > 0 {
		go s.generate(ctx, *every, *maxSize)
	}

	select {
	case <-ctx.Done():
	case err = <-served:
	}
	stop()

	shutdown, cancel := context.WithTimeout(context.Background(), config.timeout+2*dbTimeout)
	defer cancel()
	err = errors.Join(err, web.Shutdown(shutdown), s.queue.Shutdown(shutdown))
	log.Print("stopped: unfinished deliveries stay pending")
	return err
}
