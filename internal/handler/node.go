package handler

import (
	"net/http"

	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/service"
)

type NodeHandler struct {
	nodes *service.NodeService
}

func NewNodeHandler(nodes *service.NodeService) *NodeHandler {
	return &NodeHandler{nodes: nodes}
}

// HandleHeartbeat is called by agents only (see middleware.AgentAuth).
func (h *NodeHandler) HandleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var hb model.Heartbeat
	if err := decodeJSON(w, r, &hb); err != nil {
		writeError(w, r, err)
		return
	}
	reply, err := h.nodes.Heartbeat(r.Context(), hb)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, reply)
}

func (h *NodeHandler) HandleList(w http.ResponseWriter, r *http.Request) {
	nodes, err := h.nodes.List(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, nodes)
}
