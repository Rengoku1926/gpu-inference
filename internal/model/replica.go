package model

import "time"

type ReplicaStatus string

const (
	ReplicaStatusPending  ReplicaStatus = "pending"  // waiting for a node with room
	ReplicaStatusStarting ReplicaStatus = "starting" // placed; its node is loading the model
	ReplicaStatusReady    ReplicaStatus = "ready"
	ReplicaStatusDraining ReplicaStatus = "draining" // no new requests; finishing current ones
	ReplicaStatusStopped  ReplicaStatus = "stopped"
	ReplicaStatusFailed   ReplicaStatus = "failed"
)

// Replica is one copy of a model on a node: actual state, as opposed to
// Model.DesiredReplicas.
type Replica struct {
	ID         int64         `json:"id"`
	ModelID    int64         `json:"model_id"`
	NodeID     *int64        `json:"node_id,omitempty"`
	Status     ReplicaStatus `json:"status"`
	Endpoint   *string       `json:"endpoint,omitempty"`
	LastError  *string       `json:"last_error,omitempty"`
	AssignedAt *time.Time    `json:"assigned_at,omitempty"`
	ReadyAt    *time.Time    `json:"ready_at,omitempty"`
	CreatedAt  time.Time     `json:"created_at"`
	UpdatedAt  time.Time     `json:"updated_at"`
}

// Active replicas count towards a model's desired replicas.
func (r *Replica) Active() bool {
	return r.Status == ReplicaStatusPending || r.Status == ReplicaStatusStarting || r.Status == ReplicaStatusReady
}
