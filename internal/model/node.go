package model

import "time"

type NodeStatus string

const (
	NodeStatusReady NodeStatus = "ready"
	NodeStatusLost  NodeStatus = "lost" // stopped heartbeating
)

type Node struct {
	ID              int64      `json:"id"`
	Name            string     `json:"name"`
	Endpoint        string     `json:"endpoint"`
	Slots           int        `json:"slots"`
	Models          []string   `json:"models"`
	Status          NodeStatus `json:"status"`
	LastHeartbeatAt time.Time  `json:"last_heartbeat_at"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

// ReplicaState is what an agent says about a replica it was given.
type ReplicaState string

const (
	ReplicaStateStarting ReplicaState = "starting"
	ReplicaStateReady    ReplicaState = "ready"
	ReplicaStateFailed   ReplicaState = "failed"
)

type ReplicaReport struct {
	ReplicaID int64        `json:"replica_id"`
	State     ReplicaState `json:"state"`
	Error     string       `json:"error,omitempty"`
	LoadMs    int64        `json:"load_ms,omitempty"` // how long loading the model took
}

// Heartbeat is sent by an agent every few seconds.
type Heartbeat struct {
	Name     string          `json:"name"`
	Endpoint string          `json:"endpoint"` // where the router sends requests
	Slots    int             `json:"slots"`    // replicas this node can host
	Models   []string        `json:"models"`   // what its model server can serve
	Replicas []ReplicaReport `json:"replicas"`
	// Leaving is the last heartbeat of an agent shutting down: its replicas
	// are replaced now instead of after the node times out.
	Leaving bool `json:"leaving,omitempty"`
}

type Action string

const (
	ActionRun   Action = "run"   // load and serve
	ActionDrain Action = "drain" // keep loaded for requests in flight, take no new ones
)

type Assignment struct {
	ReplicaID int64  `json:"replica_id"`
	Model     string `json:"model"` // the model server's name for it (hf_repo)
	Action    Action `json:"action"`
}

// HeartbeatReply is the node's full list of work; anything not in it should
// be unloaded.
type HeartbeatReply struct {
	Assignments []Assignment `json:"assignments"`
}
