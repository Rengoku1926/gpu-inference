package model

import "time"

// Model is a registered inference model. The scaling fields are bounds set
// by users; DesiredReplicas is what the reconciler computed from them and
// from recent activity.
type Model struct {
	ID              int64      `json:"id"`
	Name            string     `json:"name"`
	Image           string     `json:"image"`
	HFRepo          string     `json:"hf_repo"`
	MinReplicas     int        `json:"min_replicas"`
	MaxReplicas     int        `json:"max_replicas"`
	BufferReplicas  int        `json:"buffer_replicas"`
	IdleTimeoutSecs int        `json:"idle_timeout_seconds"`
	MaxConcurrency  int        `json:"max_concurrency"`
	DesiredReplicas int        `json:"desired_replicas"`
	LastActiveAt    *time.Time `json:"last_active_at,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

// Scaling holds the user-set bounds. A nil field in an update is unchanged.
type Scaling struct {
	MinReplicas     *int `json:"min_replicas"`
	MaxReplicas     *int `json:"max_replicas"`
	BufferReplicas  *int `json:"buffer_replicas"`
	IdleTimeoutSecs *int `json:"idle_timeout_seconds"`
	// Requests one replica serves at once; the router queues the rest.
	MaxConcurrency *int `json:"max_concurrency"`
}

type CreateModelInput struct {
	Name   string `json:"name"`
	Image  string `json:"image"`
	HFRepo string `json:"hf_repo"`
	Scaling
}
