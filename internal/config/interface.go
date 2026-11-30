package config

import "time"

type Config struct {
	Primary    Primary
	Server     ServerConfig
	Database   DatabaseConfig
	Redis      RedisConfig
	Worker     WorkerConfig
	Reconciler ReconcilerConfig
	Inference  InferenceConfig
	Fake       FakeConfig
}

// Roles an instance can run. One binary, one image; deployments choose roles.
const (
	RoleAPI        = "api"
	RoleWorker     = "worker"
	RoleReconciler = "reconciler"
	RoleRouter     = "router"
)

type Primary struct {
	Env        string // development | production
	LogLevel   string // debug | info | warn | error
	Roles      []string
	InstanceID string // identifies this process in job leases and logs
}

type ServerConfig struct {
	Port               string
	ReadTimeout        int // seconds
	WriteTimeout       int // seconds; token streaming sets its own deadlines
	IdleTimeout        int // seconds
	ShutdownTimeout    int // seconds
	CORSAllowedOrigins []string
}

type DatabaseConfig struct {
	Host            string
	Port            int
	User            string
	Password        string
	Name            string
	SSLMode         string
	MaxConns        int
	MinConns        int
	ConnMaxLifetime int // seconds
	ConnMaxIdleTime int // seconds
}

type RedisConfig struct {
	Address  string
	Password string
	DB       int
}

type WorkerConfig struct {
	Concurrency   int
	PollInterval  time.Duration
	LeaseDuration time.Duration
	JobTimeout    time.Duration
	DrainTimeout  time.Duration
	MaxAttempts   int
	BackoffBase   time.Duration
	BackoffMax    time.Duration
}

type ReconcilerConfig struct {
	Interval      time.Duration
	ActionTimeout time.Duration
}

const (
	BackendFake   = "fake"
	BackendOpenAI = "openai" // any OpenAI-compatible server: vLLM, Ollama
)

type InferenceConfig struct {
	Backend        string
	Endpoints      []string          // base URLs without /v1, one per replica
	Headers        map[string]string // sent to endpoints; may hold secrets, don't log
	StartTimeout   time.Duration
	IdleTimeout    time.Duration
	RequestTimeout time.Duration
}

// FakeConfig tunes the stand-in engine and provisioner (INFERENCE_BACKEND=fake).
type FakeConfig struct {
	FirstTokenLatency  time.Duration
	TokenLatency       time.Duration
	EngineFailureRate  float64
	ReplicaStartDelay  time.Duration
	ReplicaFailureRate float64
}
