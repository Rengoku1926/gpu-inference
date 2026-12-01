// Package metrics exposes Prometheus metrics. Labels only ever hold registered
// model names and fixed values, so clients can't grow the number of series.
package metrics

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"
)

const scrapeTimeout = 2 * time.Second

// Outcomes of a chat request.
const (
	OutcomeOK         = "ok"
	OutcomeClientGone = "client_gone"
	OutcomeCut        = "cut"      // failed after tokens were sent
	OutcomeRejected   = "rejected" // the request was at fault
	OutcomeNoReplica  = "no_replica"
	OutcomeError      = "error"
)

// Chat is what the chat handler measures, as seen from this server. Chunks
// stand in for tokens: servers usually send one token per chunk.
type Chat struct {
	Requests *prometheus.CounterVec
	InFlight prometheus.Gauge
	TTFT     *prometheus.HistogramVec
	TPOT     *prometheus.HistogramVec
	Chunks   *prometheus.CounterVec
	Retries  *prometheus.CounterVec
}

type Metrics struct {
	Chat     Chat
	registry *prometheus.Registry
	logger   zerolog.Logger
}

func New(pool *pgxpool.Pool, logger zerolog.Logger) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		logger:   logger.With().Str("component", "metrics").Logger(),
		Chat: Chat{
			Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "gpu_chat_requests_total", Help: "Chat requests by outcome.",
			}, []string{"outcome"}),
			InFlight: prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "gpu_chat_in_flight", Help: "Chat requests being served.",
			}),
			TTFT: prometheus.NewHistogramVec(prometheus.HistogramOpts{
				Name: "gpu_chat_ttft_seconds", Help: "Time from request to first token.",
				Buckets: []float64{.025, .05, .1, .15, .2, .3, .5, .75, 1, 1.5, 2, 3, 5, 10, 20, 40, 60},
			}, []string{"model"}),
			TPOT: prometheus.NewHistogramVec(prometheus.HistogramOpts{
				Name: "gpu_chat_tpot_seconds", Help: "Mean time per output chunk after the first, per request.",
				Buckets: []float64{.0025, .005, .0075, .01, .015, .02, .03, .04, .05, .075, .1, .2, .5, 1},
			}, []string{"model"}),
			Chunks: prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "gpu_chat_output_chunks_total", Help: "Output chunks streamed to clients.",
			}, []string{"model"}),
			Retries: prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "gpu_chat_upstream_retries_total", Help: "Extra attempts needed before a replica answered.",
			}, []string{"model"}),
		},
	}
	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.Chat.Requests, m.Chat.InFlight, m.Chat.TTFT, m.Chat.TPOT, m.Chat.Chunks, m.Chat.Retries,
	)
	if pool != nil {
		m.registry.MustRegister(&stateCollector{pool: pool, logger: m.logger})
	}
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		// A database outage must not hide the metrics that don't need it.
		ErrorHandling: promhttp.ContinueOnError,
	})
}

// Finish records a stream that got as far as an open response.
func (c *Chat) Finish(model string, start, first, last time.Time, chunks int) {
	if chunks > 0 {
		c.TTFT.WithLabelValues(model).Observe(first.Sub(start).Seconds())
		c.Chunks.WithLabelValues(model).Add(float64(chunks))
	}
	if chunks > 1 {
		c.TPOT.WithLabelValues(model).Observe(last.Sub(first).Seconds() / float64(chunks-1))
	}
}

// stateCollector reads queue and replica state from Postgres at scrape time.
// Every instance reports the same numbers, so dashboards take the max.
type stateCollector struct {
	pool   *pgxpool.Pool
	logger zerolog.Logger
}

var (
	jobsDesc     = prometheus.NewDesc("gpu_jobs", "Unfinished jobs by status.", []string{"status"}, nil)
	waitDesc     = prometheus.NewDesc("gpu_jobs_oldest_wait_seconds", "How long the oldest claimable job has waited.", nil, nil)
	replicasDesc = prometheus.NewDesc("gpu_replicas", "Active replicas by model and status.", []string{"model", "status"}, nil)
	desiredDesc  = prometheus.NewDesc("gpu_replicas_desired", "Replicas each model should have.", []string{"model"}, nil)
)

func (c *stateCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- jobsDesc
	ch <- waitDesc
	ch <- replicasDesc
	ch <- desiredDesc
}

func (c *stateCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), scrapeTimeout)
	defer cancel()

	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	fail := func(d *prometheus.Desc, err error) {
		c.logger.Error().Err(err).Msg("failed to collect state metrics")
		ch <- prometheus.NewInvalidMetric(d, err)
	}

	var queued, running, wait float64
	err := c.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'queued'),
		       count(*) FILTER (WHERE status = 'running'),
		       coalesce(extract(epoch FROM now() - min(run_after) FILTER (WHERE status = 'queued' AND run_after <= now())), 0)::float8
		FROM jobs WHERE status IN ('queued', 'running')`).Scan(&queued, &running, &wait)
	if err != nil {
		fail(jobsDesc, err)
		return
	}
	gauge(jobsDesc, queued, "queued")
	gauge(jobsDesc, running, "running")
	gauge(waitDesc, wait)

	rows, err := c.pool.Query(ctx, `
		SELECT m.name, m.desired_replicas,
		       count(*) FILTER (WHERE r.status IN ('pending', 'starting')),
		       count(*) FILTER (WHERE r.status = 'ready')
		FROM models m LEFT JOIN replicas r ON r.model_id = m.id AND r.status IN ('pending', 'starting', 'ready')
		GROUP BY m.id`)
	if err != nil {
		fail(replicasDesc, err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var desired, starting, ready float64
		if err := rows.Scan(&name, &desired, &starting, &ready); err != nil {
			fail(replicasDesc, err)
			return
		}
		gauge(desiredDesc, desired, name)
		gauge(replicasDesc, starting, name, "starting")
		gauge(replicasDesc, ready, name, "ready")
	}
	if err := rows.Err(); err != nil {
		fail(replicasDesc, err)
	}
}
