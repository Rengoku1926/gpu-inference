package model

import "time"

type ReplicaStatus string

const (
	ReplicaStatusPending  ReplicaStatus = "pending"
	ReplicaStatusStarting ReplicaStatus = "starting"
	ReplicaStatusReady    ReplicaStatus = "ready"
	ReplicaStatusDraining ReplicaStatus = "draining"
	ReplicaStatusStopped  ReplicaStatus = "stopped"
	ReplicaStatusFailed   ReplicaStatus = "failed"
)

// Replica is one running (or starting) copy of a model: actual state, as
// opposed to Model.DesiredReplicas.
type Replica struct {
	ID        int64         `json:"id"`
	ModelID   int64         `json:"model_id"`
	Status    ReplicaStatus `json:"status"`
	Endpoint  *string       `json:"endpoint,omitempty"`
	LastError *string       `json:"last_error,omitempty"`
	CreatedAt time.Time     `json:"created_at"`
	UpdatedAt time.Time     `json:"updated_at"`
}

type UpdateModelInput struct {
	DesiredReplicas *int `json:"desired_replicas"`
}
