package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// AgentConfig is for cmd/workeragent, which runs on each node.
type AgentConfig struct {
	Env             string
	LogLevel        string
	ControlPlaneURL string
	Token           string
	Name            string
	Endpoint        string   // what the router calls
	Runtime         string   // ollama | openai
	RuntimeURL      string   // what the agent calls; defaults to Endpoint
	Models          []string // if set, reported without asking the model server
	Headers         map[string]string
	Slots           int
	Interval        time.Duration
	LoadTimeout     time.Duration
	HealthFailures  int
}

func LoadAgent(path string) (*AgentConfig, error) {
	if err := godotenv.Load(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("failed to load env file %s: %w", path, err)
	}
	host, _ := os.Hostname()
	c := &AgentConfig{
		Env:             getEnv("APP_ENV", "development"),
		LogLevel:        getEnv("LOG_LEVEL", "info"),
		ControlPlaneURL: strings.TrimRight(getEnv("CONTROL_PLANE_URL", "http://localhost:8080"), "/"),
		Token:           getEnv("AGENT_TOKEN", ""),
		Name:            getEnv("AGENT_NAME", host),
		Endpoint:        strings.TrimRight(getEnv("AGENT_ENDPOINT", ""), "/"),
		Runtime:         getEnv("AGENT_RUNTIME", "ollama"),
		Slots:           getEnvInt("AGENT_SLOTS", 1),
		Interval:        getEnvDuration("AGENT_HEARTBEAT_INTERVAL", 2*time.Second),
		LoadTimeout:     getEnvDuration("AGENT_LOAD_TIMEOUT", 10*time.Minute),
		HealthFailures:  getEnvInt("AGENT_HEALTH_FAILURES", 3),
	}
	c.RuntimeURL = strings.TrimRight(getEnv("AGENT_RUNTIME_URL", c.Endpoint), "/")
	for _, m := range strings.Split(getEnv("AGENT_MODELS", ""), ",") {
		if m = strings.TrimSpace(m); m != "" {
			c.Models = append(c.Models, m)
		}
	}
	headers, err := ParseHeaders(getEnv("UPSTREAM_HEADERS", ""))
	if err != nil {
		return nil, fmt.Errorf("invalid config: UPSTREAM_HEADERS: %w", err)
	}
	c.Headers = headers

	var problems []string
	for name, v := range map[string]string{"CONTROL_PLANE_URL": c.ControlPlaneURL, "AGENT_ENDPOINT": c.Endpoint, "AGENT_RUNTIME_URL": c.RuntimeURL} {
		if u, err := url.Parse(v); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			problems = append(problems, name+" must be an http(s) URL")
		}
	}
	if len(c.Token) < 16 {
		problems = append(problems, "AGENT_TOKEN of at least 16 characters is required")
	}
	if c.Runtime != "ollama" && c.Runtime != "openai" {
		problems = append(problems, "AGENT_RUNTIME must be ollama or openai")
	}
	if c.Slots < 0 || c.Interval <= 0 || c.LoadTimeout <= 0 || c.HealthFailures < 1 {
		problems = append(problems, "AGENT_SLOTS, AGENT_HEARTBEAT_INTERVAL, AGENT_LOAD_TIMEOUT and AGENT_HEALTH_FAILURES must be positive")
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("invalid config: %s", strings.Join(problems, "; "))
	}
	return c, nil
}
