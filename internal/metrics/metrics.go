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

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

const scrapeTimeout = 2 * time.Second

var startBuckets = []float64{.5, 1, 2, 3, 5, 10, 15, 20, 30, 45, 60, 90, 120, 180, 300, 600}

// Outcomes of a chat request.
const (
	OutcomeOK         = "ok"
	OutcomeClientGone = "client_gone"
	OutcomeCut        = "cut"      // failed after tokens were sent
	OutcomeRejected   = "rejected" // the request was at fault
	OutcomeNoReplica  = "no_replica"
	OutcomeShed       = "shed" // turned away by admission control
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

// Replicas measures cold starts.
type Replicas struct {
	Start *prometheus.HistogramVec // created to ready: waiting for a node, then loading
	Load  *prometheus.HistogramVec // loading only, as the agent measured it
}

// ReplicaReady implements service.StartObserver. Replicas don't carry their
// model name, so these are labelled by nothing: per-model start times are in
// the logs.
func (r *Replicas) ReplicaReady(rep *model.Replica, loadMs int64) {
	r.Start.WithLabelValues().Observe(rep.ReadyAt.Sub(rep.CreatedAt).Seconds())
	r.Load.WithLabelValues().Observe(float64(loadMs) / 1000)
}

// Router measures admission control. Methods do nothing on a nil *Router,
// so tests can leave it out.
type Router struct {
	depth    *prometheus.GaugeVec
	wait     *prometheus.HistogramVec
	shed     *prometheus.CounterVec
	breakers *prometheus.CounterVec
}

func (r *Router) QueueDepth(model string, n int) {
	if r != nil {
		r.depth.WithLabelValues(model).Set(float64(n))
	}
}

func (r *Router) QueueWait(model string, d time.Duration) {
	if r != nil {
		r.wait.WithLabelValues(model).Observe(d.Seconds())
	}
}

func (r *Router) Shed(model, reason string) {
	if r != nil {
		r.shed.WithLabelValues(model, reason).Inc()
	}
}

func (r *Router) Breaker(to string) {
	if r != nil {
		r.breakers.WithLabelValues(to).Inc()
	}
}

type Metrics struct {
	Chat     Chat
	Replicas Replicas
	Router   Router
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
		Router: Router{
			depth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
				Name: "gpu_router_queue_depth", Help: "Requests waiting for a free slot on a replica.",
			}, []string{"model"}),
			wait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
				Name: "gpu_router_queue_wait_seconds", Help: "How long requests that had to wait waited for a slot.",
				Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2, 3, 5, 10, 20, 30, 60},
			}, []string{"model"}),
			shed: prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "gpu_router_shed_total", Help: "Requests turned away before reaching a replica, by reason.",
			}, []string{"model", "reason"}),
			breakers: prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "gpu_router_breaker_transitions_total", Help: "Replica circuit breakers opening and closing.",
			}, []string{"to"}),
		},
		Replicas: Replicas{
			Start: prometheus.NewHistogramVec(prometheus.HistogramOpts{
				Name: "gpu_replica_start_seconds", Help: "From a replica being added to it serving: the cold start.",
				Buckets: startBuckets,
			}, nil),
			Load: prometheus.NewHistogramVec(prometheus.HistogramOpts{
				Name: "gpu_replica_load_seconds", Help: "Time the agent took to load the model.",
				Buckets: startBuckets,
			}, nil),
		},
	}
	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.Chat.Requests, m.Chat.InFlight, m.Chat.TTFT, m.Chat.TPOT, m.Chat.Chunks, m.Chat.Retries, m.Replicas.Start, m.Replicas.Load,
		m.Router.depth, m.Router.wait, m.Router.shed, m.Router.breakers,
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
	nodesDesc    = prometheus.NewDesc("gpu_nodes", "Nodes by status.", []string{"status"}, nil)
	slotsDesc    = prometheus.NewDesc("gpu_node_slots", "Replica slots on ready nodes, and how many are used.", []string{"state"}, nil)
	desiredDesc  = prometheus.NewDesc("gpu_replicas_desired", "Replicas each model should have.", []string{"model"}, nil)
)

func (c *stateCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- jobsDesc
	ch <- waitDesc
	ch <- replicasDesc
	ch <- desiredDesc
	ch <- nodesDesc
	ch <- slotsDesc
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
		       count(*) FILTER (WHERE r.status = 'pending'),
		       count(*) FILTER (WHERE r.status = 'starting'),
		       count(*) FILTER (WHERE r.status = 'ready'),
		       count(*) FILTER (WHERE r.status = 'draining')
		FROM models m LEFT JOIN replicas r ON r.model_id = m.id AND r.status IN ('pending', 'starting', 'ready', 'draining')
		GROUP BY m.id`)
	if err != nil {
		fail(replicasDesc, err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var desired, pending, starting, ready, draining float64
		if err := rows.Scan(&name, &desired, &pending, &starting, &ready, &draining); err != nil {
			fail(replicasDesc, err)
			return
		}
		gauge(desiredDesc, desired, name)
		gauge(replicasDesc, pending, name, "pending")
		gauge(replicasDesc, starting, name, "starting")
		gauge(replicasDesc, ready, name, "ready")
		gauge(replicasDesc, draining, name, "draining")
	}
	if err := rows.Err(); err != nil {
		fail(replicasDesc, err)
		return
	}

	var ready, lost, slots, used float64
	err = c.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'ready'), count(*) FILTER (WHERE status = 'lost'),
		       coalesce(sum(slots) FILTER (WHERE status = 'ready'), 0),
		       (SELECT count(*) FROM replicas r JOIN nodes n ON n.id = r.node_id
		        WHERE n.status = 'ready' AND r.status IN ('starting', 'ready', 'draining'))
		FROM nodes`).Scan(&ready, &lost, &slots, &used)
	if err != nil {
		fail(nodesDesc, err)
		return
	}
	gauge(nodesDesc, ready, "ready")
	gauge(nodesDesc, lost, "lost")
	gauge(slotsDesc, slots, "total")
	gauge(slotsDesc, used, "used")
}
