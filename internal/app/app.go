// Package app builds the whole application from config: connections,
// repositories, services, handlers, HTTP server and background workers.
// It keeps cmd/server/main.go down to "load config, build, run".
package app

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"

	"github.com/Rengoku1926/gpu-inference/internal/agent"
	"github.com/Rengoku1926/gpu-inference/internal/config"
	"github.com/Rengoku1926/gpu-inference/internal/database"
	"github.com/Rengoku1926/gpu-inference/internal/handler"
	"github.com/Rengoku1926/gpu-inference/internal/inference"
	"github.com/Rengoku1926/gpu-inference/internal/metrics"
	"github.com/Rengoku1926/gpu-inference/internal/reconciler"
	"github.com/Rengoku1926/gpu-inference/internal/repository"
	"github.com/Rengoku1926/gpu-inference/internal/router"
	"github.com/Rengoku1926/gpu-inference/internal/server"
	"github.com/Rengoku1926/gpu-inference/internal/service"
	"github.com/Rengoku1926/gpu-inference/internal/worker"
)

type App struct {
	logger  zerolog.Logger
	pool    *pgxpool.Pool
	redis   *redis.Client
	server  *server.Server
	workers *worker.Runner
}

func New(ctx context.Context, cfg *config.Config, logger zerolog.Logger) (*App, error) {
	logger = logger.With().Str("instance_id", cfg.Primary.InstanceID).Logger()

	pool, err := database.Connect(ctx, cfg.Database)
	if err != nil {
		return nil, err
	}
	logger.Info().Str("host", cfg.Database.Host).Int("port", cfg.Database.Port).Msg("connected to postgres")

	redisClient, err := database.ConnectRedis(ctx, cfg.Redis, logger)
	if err != nil {
		pool.Close()
		return nil, err
	}
	logger.Info().Str("addr", cfg.Redis.Address).Msg("connected to redis")

	modelRepo := repository.NewModelRepository(pool)
	replicaRepo := repository.NewReplicaRepository(pool)
	jobRepo := repository.NewJobRepository(pool)
	nodeRepo := repository.NewNodeRepository(pool)

	metric := metrics.New(pool, logger)
	handlers := server.Handlers{Health: handler.NewHealthHandler(pool, redisClient), Metrics: metric.Handler()}
	var workers []worker.Worker

	nodeService := service.NewNodeService(nodeRepo, replicaRepo, cfg.Reconciler.DrainGrace, &metric.Replicas, logger)
	if cfg.HasRole(config.RoleAPI) {
		handlers.Node = handler.NewNodeHandler(nodeService)
	}

	var engine worker.Engine = inference.NewFakeEngine(inference.FakeConfig{
		FirstTokenLatency: cfg.Fake.FirstTokenLatency,
		TokenLatency:      cfg.Fake.TokenLatency,
		FailureRate:       cfg.Fake.EngineFailureRate,
	})
	if cfg.Inference.Backend == config.BackendOpenAI {
		rt := router.New(router.Config{
			StartTimeout:   cfg.Inference.StartTimeout,
			IdleTimeout:    cfg.Inference.IdleTimeout,
			RequestTimeout: cfg.Inference.RequestTimeout,
			Headers:        cfg.Inference.Headers,

			Policy:          router.Policy(cfg.Inference.Policy),
			MaxQueue:        cfg.Inference.MaxQueue,
			QueueTimeout:    cfg.Inference.QueueTimeout,
			BreakerFailures: cfg.Inference.BreakerFailures,
			BreakerCooldown: cfg.Inference.BreakerCooldown,
			Metrics:         &metric.Router,
		}, modelRepo, replicaRepo, modelRepo, logger)
		engine = inference.NewOpenAIEngine(rt)
		workers = append(workers, rt) // keeps models in use from scaling down
		if cfg.HasRole(config.RoleRouter) {
			handlers.Chat = handler.NewChatHandler(rt, &metric.Chat)
		}
	}

	if cfg.HasRole(config.RoleAPI) {
		modelService := service.NewModelService(modelRepo, replicaRepo, logger)
		jobService := service.NewJobService(jobRepo, modelRepo, cfg.Worker.MaxAttempts, logger)
		handlers.Model = handler.NewModelHandler(modelService)
		handlers.Job = handler.NewJobHandler(jobService)
	}

	if cfg.HasRole(config.RoleWorker) {
		workers = append(workers, worker.NewPool(worker.PoolConfig{
			WorkerID:      cfg.Primary.InstanceID,
			Concurrency:   cfg.Worker.Concurrency,
			PollInterval:  cfg.Worker.PollInterval,
			LeaseDuration: cfg.Worker.LeaseDuration,
			JobTimeout:    cfg.Worker.JobTimeout,
			DrainTimeout:  cfg.Worker.DrainTimeout,
			BackoffBase:   cfg.Worker.BackoffBase,
			BackoffMax:    cfg.Worker.BackoffMax,
		}, jobRepo, engine, logger))
	}

	if cfg.HasRole(config.RoleReconciler) {
		workers = append(workers,
			reconciler.New(reconciler.Config{
				Interval:     cfg.Reconciler.Interval,
				NodeTimeout:  cfg.Reconciler.NodeTimeout,
				StartTimeout: cfg.Reconciler.StartTimeout,
			}, pool, modelRepo, replicaRepo, nodeRepo, logger),
			reconciler.NewReaper(cfg.Reconciler.Interval, cfg.Worker.LeaseDuration, jobRepo, logger))

		// With no model server, simulated nodes run in-process so scaling
		// and placement still work end to end.
		if cfg.Inference.Backend == config.BackendFake {
			for i := range cfg.Fake.Nodes {
				workers = append(workers, agent.New(agent.Config{
					Name:           fmt.Sprintf("fake-%d", i+1),
					Endpoint:       fmt.Sprintf("fake://node-%d", i+1),
					Slots:          cfg.Fake.NodeSlots,
					Interval:       cfg.Reconciler.Interval,
					LoadTimeout:    cfg.Reconciler.StartTimeout,
					HealthFailures: 3,
				}, &agent.Fake{LoadDelay: cfg.Fake.ReplicaStartDelay, FailureRate: cfg.Fake.ReplicaFailureRate}, nodeService, logger))
			}
		}
	}

	logger.Info().Strs("roles", cfg.Primary.Roles).Msg("application built")

	return &App{
		logger:  logger,
		pool:    pool,
		redis:   redisClient,
		server:  server.New(cfg.Server, logger, server.NewRouter(cfg.Server, logger, handlers)),
		workers: worker.NewRunner(logger, workers...),
	}, nil
}

// Run blocks until ctx is cancelled or a component fails. Either way every
// component is stopped before it returns.
func (a *App) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return a.server.Start(ctx) })
	g.Go(func() error { return a.workers.Run(ctx) })
	return g.Wait()
}

// Close releases connections. Call it after Run returns.
func (a *App) Close() {
	if err := a.redis.Close(); err != nil {
		a.logger.Warn().Err(err).Msg("failed to close redis")
	}
	a.pool.Close()
	a.logger.Info().Msg("connections closed")
}
