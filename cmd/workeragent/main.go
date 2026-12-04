// Command workeragent runs on each node, next to its model server (Ollama or
// vLLM), and connects it to the control plane.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/Rengoku1926/gpu-inference/internal/agent"
	"github.com/Rengoku1926/gpu-inference/internal/config"
	"github.com/Rengoku1926/gpu-inference/internal/logger"
)

func main() {
	cfg, err := config.LoadAgent(".env.agent")
	if err != nil {
		logger.Log.Fatal().Err(err).Msg("failed to load config")
	}
	log := logger.Init(cfg.Env, cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var runtime agent.Runtime = agent.NewOllama(cfg.RuntimeURL, cfg.Headers)
	if cfg.Runtime == "openai" {
		runtime = agent.NewOpenAI(cfg.RuntimeURL, cfg.Headers)
	}
	if len(cfg.Models) > 0 {
		runtime = agent.Fixed{Runtime: runtime, Names: cfg.Models}
	}
	a := agent.New(agent.Config{
		Name:           cfg.Name,
		Endpoint:       cfg.Endpoint,
		Slots:          cfg.Slots,
		Interval:       cfg.Interval,
		LoadTimeout:    cfg.LoadTimeout,
		HealthFailures: cfg.HealthFailures,
	}, runtime, agent.NewHTTPControlPlane(cfg.ControlPlaneURL, cfg.Token), log)

	if err := a.Run(ctx); err != nil {
		log.Error().Err(err).Msg("agent stopped")
		os.Exit(1)
	}
}
