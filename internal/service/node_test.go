package service

import (
	"errors"
	"strings"
	"testing"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
)

func TestValidateHeartbeat(t *testing.T) {
	good := func() model.Heartbeat {
		return model.Heartbeat{Name: "gpu-1.us_east", Endpoint: "http://10.0.0.5:11434", Slots: 4,
			Replicas: []model.ReplicaReport{{ReplicaID: 1, State: model.ReplicaStateReady}}}
	}
	hb := good()
	if err := validateHeartbeat(&hb); err != nil || hb.Models == nil {
		t.Fatalf("valid heartbeat: %v (models %v)", err, hb.Models)
	}
	for name, change := range map[string]func(*model.Heartbeat){
		"empty name":      func(h *model.Heartbeat) { h.Name = "" },
		"name with slash": func(h *model.Heartbeat) { h.Name = "a/b" },
		"long name":       func(h *model.Heartbeat) { h.Name = strings.Repeat("a", 64) },
		"no scheme":       func(h *model.Heartbeat) { h.Endpoint = "10.0.0.5:11434" },
		"file scheme":     func(h *model.Heartbeat) { h.Endpoint = "file:///etc/passwd" },
		"ftp scheme":      func(h *model.Heartbeat) { h.Endpoint = "ftp://a:1" },
		"query":           func(h *model.Heartbeat) { h.Endpoint = "http://a:1/?x=1" },
		"negative slots":  func(h *model.Heartbeat) { h.Slots = -1 },
		"too many slots":  func(h *model.Heartbeat) { h.Slots = MaxNodeSlots + 1 },
		"unknown state":   func(h *model.Heartbeat) { h.Replicas[0].State = "running" },
	} {
		hb := good()
		change(&hb)
		if err := validateHeartbeat(&hb); !errors.Is(err, errs.ErrValidation) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}
