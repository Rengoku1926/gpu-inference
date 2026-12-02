package server

import (
	"net/http"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/config"
	"github.com/Rengoku1926/gpu-inference/internal/handler"
	"github.com/Rengoku1926/gpu-inference/internal/middleware"
)

// Handlers is everything the router needs, built by the app package. Model
// and Job are nil when this instance doesn't run the api role, and Chat when
// it doesn't run the router role; health
// endpoints are always served so every role can be probed.
type Handlers struct {
	Health  *handler.HealthHandler
	Model   *handler.ModelHandler
	Job     *handler.JobHandler
	Chat    *handler.ChatHandler
	Node    *handler.NodeHandler
	Metrics http.Handler
}

func NewRouter(cfg config.ServerConfig, logger zerolog.Logger, h Handlers) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", h.Health.HandleLiveness)
	mux.HandleFunc("GET /readyz", h.Health.HandleReadiness)

	if h.Metrics != nil {
		mux.Handle("GET /metrics", h.Metrics)
	}

	if h.Model != nil {
		mux.HandleFunc("POST /api/v1/models", h.Model.HandleRegister)
		mux.HandleFunc("GET /api/v1/models", h.Model.HandleList)
		mux.HandleFunc("GET /api/v1/models/{name}", h.Model.HandleGetByName)
		mux.HandleFunc("PATCH /api/v1/models/{name}", h.Model.HandleUpdate)
		mux.HandleFunc("GET /api/v1/models/{name}/replicas", h.Model.HandleListReplicas)
	}

	if h.Job != nil {
		mux.HandleFunc("POST /api/v1/models/{name}/jobs", h.Job.HandleSubmit)
		mux.HandleFunc("GET /api/v1/jobs", h.Job.HandleList)
		mux.HandleFunc("GET /api/v1/jobs/{id}", h.Job.HandleGet)
	}

	if h.Node != nil {
		mux.Handle("POST /api/v1/nodes/heartbeat", middleware.AgentAuth(cfg.AgentToken, http.HandlerFunc(h.Node.HandleHeartbeat)))
		mux.HandleFunc("GET /api/v1/nodes", h.Node.HandleList)
	}

	if h.Chat != nil {
		mux.HandleFunc("POST /v1/chat/completions", h.Chat.HandleCompletions)
	}

	return middleware.Chain(mux,
		middleware.RequestID,
		middleware.Logger(logger),
		middleware.Recover,
		middleware.CORS(cfg.CORSAllowedOrigins),
	)
}
