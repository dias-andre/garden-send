package main

// Metrics of the running process, scraped from serve by Prometheus. The default
// registry also exports the memory, goroutines, CPU and GC of the process.
// garden exposes no counters, so they are kept by the worker and the hooks.

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	attemptsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "garden_send_attempts_total", Help: "SMTP attempts by result.",
	}, []string{"result"})
	deliveriesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "garden_send_deliveries_total", Help: "Deliveries finished, by status.",
	}, []string{"status"})
	retriesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "garden_send_retries_total", Help: "Retries scheduled.",
	})
	sendSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "garden_send_send_duration_seconds", Help: "Duration of an SMTP attempt.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
	})
	queueItems = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "garden_send_queue_items", Help: "Deliveries in the queue which are not finished.",
	})
	workerCount = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "garden_send_workers", Help: "Configured workers.",
	})
	busyWorkers = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "garden_send_busy_workers", Help: "Workers running an attempt.",
	})
	backoffWorkers = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "garden_send_backoff_workers", Help: "Workers held by a retry delay.",
	})
)

func observeAttempt(took time.Duration, err error) {
	result := "accepted"
	if err != nil {
		result = "failed"
	}
	attemptsTotal.WithLabelValues(result).Inc()
	sendSeconds.Observe(took.Seconds())
}

// observeBackoff counts retries and the workers which garden holds while they
// wait. It calls b right before the delay.
func observeBackoff(b func(int) time.Duration) func(int) time.Duration {
	return func(retry int) time.Duration {
		delay := b(retry)
		retriesTotal.Inc()
		backoffWorkers.Inc()
		time.AfterFunc(delay, backoffWorkers.Dec)
		return delay
	}
}
