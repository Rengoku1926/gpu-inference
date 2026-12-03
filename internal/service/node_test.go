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

func TestValidateScaling(t *testing.T) {
	n := func(v int) *int { return &v }
	for _, tc := range []struct {
		in model.Scaling
		ok bool
	}{
		{model.Scaling{MaxConcurrency: n(1)}, true},
		{model.Scaling{MaxConcurrency: n(MaxMaxConcurrency)}, true},
		{model.Scaling{MaxConcurrency: n(0)}, false},
		{model.Scaling{MaxConcurrency: n(MaxMaxConcurrency + 1)}, false},
		{model.Scaling{MaxReplicas: n(MaxReplicas + 1)}, false},
		{model.Scaling{IdleTimeoutSecs: n(0)}, false},
	} {
		err := validateScaling(tc.in)
		if tc.ok != (err == nil) || (err != nil && !errors.Is(err, errs.ErrValidation)) {
			t.Errorf("%+v: got %v", tc.in, err)
		}
	}
}

func TestApplyDefaults(t *testing.T) {
	var s model.Scaling
	applyDefaults(&s)
	got := [5]int{*s.MinReplicas, *s.MaxReplicas, *s.BufferReplicas, *s.IdleTimeoutSecs, *s.MaxConcurrency}
	if want := [5]int{0, 1, 0, 300, 8}; got != want {
		t.Fatalf("min/max/buffer/idle/concurrency = %v, want %v", got, want)
	}
	four := 4
	s = model.Scaling{MinReplicas: &four, MaxConcurrency: &four}
	applyDefaults(&s)
	if *s.MaxReplicas != 4 || *s.MaxConcurrency != 4 {
		t.Fatalf("max_replicas %d, max_concurrency %d: given values and min must be kept", *s.MaxReplicas, *s.MaxConcurrency)
	}
}
