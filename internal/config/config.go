package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// Load reads the env file at path if it exists, then builds the config from
// the environment. Real environment variables win over the file, so the same
// binary works locally with .env.local and in production with injected env.
func Load(path string) (*Config, error) {
	if err := godotenv.Load(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("failed to load env file %s: %w", path, err)
	}

	cfg := &Config{
		Primary: Primary{
			Env:        getEnv("APP_ENV", "development"),
			LogLevel:   getEnv("LOG_LEVEL", "info"),
			Roles:      getEnvList("APP_ROLES", "api,worker,reconciler"),
			InstanceID: getEnv("INSTANCE_ID", defaultInstanceID()),
		},
		Server: ServerConfig{
			Port:               getEnv("SERVER_PORT", "8080"),
			ReadTimeout:        getEnvInt("SERVER_READ_TIMEOUT", 15),
			WriteTimeout:       getEnvInt("SERVER_WRITE_TIMEOUT", 30),
			IdleTimeout:        getEnvInt("SERVER_IDLE_TIMEOUT", 60),
			ShutdownTimeout:    getEnvInt("SERVER_SHUTDOWN_TIMEOUT", 15),
			CORSAllowedOrigins: getEnvList("SERVER_CORS_ALLOWED_ORIGINS", "http://localhost:3000"),
			AgentToken:         getEnv("AGENT_TOKEN", ""),
		},
		Database: DatabaseConfig{
			Host:            getEnv("DB_HOST", "localhost"),
			Port:            getEnvInt("DB_PORT", 5433),
			User:            getEnv("DB_USER", "gpu"),
			Password:        getEnv("DB_PASSWORD", ""),
			Name:            getEnv("DB_NAME", "gpu"),
			SSLMode:         getEnv("DB_SSL_MODE", "disable"),
			MaxConns:        getEnvInt("DB_MAX_CONNS", 25),
			MinConns:        getEnvInt("DB_MIN_CONNS", 2),
			ConnMaxLifetime: getEnvInt("DB_CONN_MAX_LIFETIME", 300),
			ConnMaxIdleTime: getEnvInt("DB_CONN_MAX_IDLE_TIME", 60),
		},
		Redis: RedisConfig{
			Address:  getEnv("REDIS_ADDR", "localhost:6379"),
			Password: getEnv("REDIS_PASSWORD", ""),
			DB:       getEnvInt("REDIS_DB", 0),
		},
		Worker: WorkerConfig{
			Concurrency:   getEnvInt("WORKER_CONCURRENCY", 8),
			PollInterval:  getEnvDuration("WORKER_POLL_INTERVAL", 250*time.Millisecond),
			LeaseDuration: getEnvDuration("WORKER_LEASE_DURATION", 30*time.Second),
			JobTimeout:    getEnvDuration("WORKER_JOB_TIMEOUT", 2*time.Minute),
			DrainTimeout:  getEnvDuration("WORKER_DRAIN_TIMEOUT", 20*time.Second),
			MaxAttempts:   getEnvInt("JOB_MAX_ATTEMPTS", 3),
			BackoffBase:   getEnvDuration("JOB_BACKOFF_BASE", time.Second),
			BackoffMax:    getEnvDuration("JOB_BACKOFF_MAX", time.Minute),
		},
		Reconciler: ReconcilerConfig{
			Interval:     getEnvDuration("RECONCILE_INTERVAL", 2*time.Second),
			NodeTimeout:  getEnvDuration("NODE_TIMEOUT", 10*time.Second),
			StartTimeout: getEnvDuration("REPLICA_START_TIMEOUT", 10*time.Minute),
			DrainGrace:   getEnvDuration("REPLICA_DRAIN_GRACE", 30*time.Second),
		},
		Inference: InferenceConfig{
			Backend:        getEnv("INFERENCE_BACKEND", BackendFake),
			StartTimeout:   getEnvDuration("UPSTREAM_START_TIMEOUT", time.Minute),
			IdleTimeout:    getEnvDuration("UPSTREAM_IDLE_TIMEOUT", time.Minute),
			RequestTimeout: getEnvDuration("UPSTREAM_REQUEST_TIMEOUT", 5*time.Minute),

			Policy:          getEnv("ROUTER_POLICY", PolicyLeastOutstanding),
			MaxQueue:        getEnvInt("ROUTER_MAX_QUEUE", 100),
			QueueTimeout:    getEnvDuration("ROUTER_QUEUE_TIMEOUT", 5*time.Second),
			BreakerFailures: getEnvInt("ROUTER_BREAKER_FAILURES", 3),
			BreakerCooldown: getEnvDuration("ROUTER_BREAKER_COOLDOWN", 5*time.Second),
		},
		Fake: FakeConfig{
			FirstTokenLatency:  getEnvDuration("FAKE_FIRST_TOKEN_LATENCY", 50*time.Millisecond),
			TokenLatency:       getEnvDuration("FAKE_TOKEN_LATENCY", 10*time.Millisecond),
			EngineFailureRate:  getEnvFloat("FAKE_ENGINE_FAILURE_RATE", 0),
			ReplicaStartDelay:  getEnvDuration("FAKE_REPLICA_START_DELAY", 500*time.Millisecond),
			Nodes:              getEnvInt("FAKE_NODES", 2),
			NodeSlots:          getEnvInt("FAKE_NODE_SLOTS", 4),
			ReplicaFailureRate: getEnvFloat("FAKE_REPLICA_FAILURE_RATE", 0),
		},
	}

	headers, err := ParseHeaders(getEnv("UPSTREAM_HEADERS", ""))
	if err != nil {
		return nil, fmt.Errorf("invalid config: UPSTREAM_HEADERS: %w", err)
	}
	cfg.Inference.Headers = headers

	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	return cfg, nil
}

func (c *Config) IsProduction() bool { return c.Primary.Env == "production" }

func (c *Config) HasRole(role string) bool { return slices.Contains(c.Primary.Roles, role) }

func (c *Config) validate() error {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	if c.Primary.Env != "development" && c.Primary.Env != "production" {
		add("APP_ENV must be development or production")
	}
	if len(c.Primary.Roles) == 0 {
		add("APP_ROLES must list at least one of api, worker, reconciler, router")
	}
	for _, role := range c.Primary.Roles {
		if role != RoleAPI && role != RoleWorker && role != RoleReconciler && role != RoleRouter {
			add("APP_ROLES has unknown role %q", role)
		}
	}
	if c.Server.Port == "" {
		add("SERVER_PORT is required")
	}
	if c.IsProduction() && c.Database.Password == "" {
		add("DB_PASSWORD is required in production")
	}
	if c.Database.MinConns > c.Database.MaxConns {
		add("DB_MIN_CONNS cannot exceed DB_MAX_CONNS")
	}

	w := c.Worker
	if w.Concurrency < 1 {
		add("WORKER_CONCURRENCY must be at least 1")
	}
	if w.PollInterval <= 0 {
		add("WORKER_POLL_INTERVAL must be positive")
	}
	if w.LeaseDuration < 3*time.Second {
		add("WORKER_LEASE_DURATION must be at least 3s")
	}
	if w.JobTimeout <= 0 || w.DrainTimeout <= 0 {
		add("WORKER_JOB_TIMEOUT and WORKER_DRAIN_TIMEOUT must be positive")
	}
	if w.MaxAttempts < 1 {
		add("JOB_MAX_ATTEMPTS must be at least 1")
	}
	if w.BackoffBase <= 0 || w.BackoffMax < w.BackoffBase {
		add("JOB_BACKOFF_BASE must be positive and not above JOB_BACKOFF_MAX")
	}
	// Workers need enough connections for every in-flight job's lease writes.
	if c.HasRole(RoleWorker) && c.Database.MaxConns < w.Concurrency+2 {
		add("DB_MAX_CONNS (%d) must be at least WORKER_CONCURRENCY+2 (%d)", c.Database.MaxConns, w.Concurrency+2)
	}

	rc := c.Reconciler
	if rc.Interval <= 0 || rc.StartTimeout <= 0 || rc.DrainGrace < 0 {
		add("RECONCILE_INTERVAL and REPLICA_START_TIMEOUT must be positive, REPLICA_DRAIN_GRACE not negative")
	}
	if rc.NodeTimeout < 2*rc.Interval {
		add("NODE_TIMEOUT must be at least twice RECONCILE_INTERVAL")
	}
	// Agents send this to register nodes, and the router sends prompts to
	// whatever nodes register.
	if c.HasRole(RoleAPI) && c.Inference.Backend == BackendOpenAI && len(c.Server.AgentToken) < 16 {
		add("AGENT_TOKEN of at least 16 characters is required with INFERENCE_BACKEND=openai")
	}
	if c.Inference.Backend == BackendFake && c.HasRole(RoleReconciler) && (c.Fake.Nodes < 0 || c.Fake.NodeSlots < 0) {
		add("FAKE_NODES and FAKE_NODE_SLOTS must not be negative")
	}

	in := c.Inference
	switch in.Backend {
	case BackendFake:
		if c.HasRole(RoleRouter) {
			add("the router role needs INFERENCE_BACKEND=openai")
		}
	case BackendOpenAI:
		if in.StartTimeout <= 0 || in.IdleTimeout <= 0 || in.RequestTimeout < in.StartTimeout {
			add("UPSTREAM_* timeouts must be positive, and UPSTREAM_REQUEST_TIMEOUT not below UPSTREAM_START_TIMEOUT")
		}
		if in.Policy != PolicyLeastOutstanding && in.Policy != PolicyRoundRobin {
			add("ROUTER_POLICY must be least_outstanding or round_robin")
		}
		if in.MaxQueue < 1 || in.QueueTimeout <= 0 || in.BreakerFailures < 1 || in.BreakerCooldown <= 0 {
			add("ROUTER_MAX_QUEUE, ROUTER_QUEUE_TIMEOUT, ROUTER_BREAKER_FAILURES and ROUTER_BREAKER_COOLDOWN must be positive")
		}
		if in.QueueTimeout >= in.StartTimeout {
			add("ROUTER_QUEUE_TIMEOUT must be below UPSTREAM_START_TIMEOUT, or requests time out before they are shed")
		}
	default:
		add("INFERENCE_BACKEND must be fake or openai")
	}

	if c.Fake.EngineFailureRate < 0 || c.Fake.EngineFailureRate > 1 ||
		c.Fake.ReplicaFailureRate < 0 || c.Fake.ReplicaFailureRate > 1 {
		add("FAKE_*_FAILURE_RATE must be between 0 and 1")
	}

	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

func (d DatabaseConfig) DSN() string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(d.User, d.Password),
		Host:     fmt.Sprintf("%s:%d", d.Host, d.Port),
		Path:     d.Name,
		RawQuery: "sslmode=" + d.SSLMode,
	}
	return u.String()
}

func defaultInstanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return fallback
}

func getEnvFloat(key string, fallback float64) float64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return fallback
}

// getEnvDuration accepts Go durations like 250ms, 30s or 2m.
func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

// ParseHeaders reads Name=value,Name=value. Values can't contain commas.
func ParseHeaders(s string) (map[string]string, error) {
	out := map[string]string{}
	for item := range strings.SplitSeq(s, ",") {
		if item = strings.TrimSpace(item); item == "" {
			continue
		}
		name, value, ok := strings.Cut(item, "=")
		if !ok || name == "" || value == "" {
			return nil, errors.New("must look like Name=value,Name=value")
		}
		out[name] = value
	}
	return out, nil
}

func getEnvList(key, fallback string) []string {
	var out []string
	for item := range strings.SplitSeq(getEnv(key, fallback), ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}
