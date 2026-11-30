// Package provisioner starts and stops model replicas. The fake one stands
// in when there is no model server; Static uses servers that already exist.
package provisioner

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

type FakeConfig struct {
	StartDelay  time.Duration // stands in for the cold start
	FailureRate float64       // 0..1
}

type Fake struct {
	cfg FakeConfig
}

func NewFake(cfg FakeConfig) *Fake {
	return &Fake{cfg: cfg}
}

var ErrSimulatedStartFailure = errors.New("simulated replica start failure")

func (f *Fake) Start(ctx context.Context, m *model.Model, r *model.Replica) (string, error) {
	if f.cfg.FailureRate > 0 && rand.Float64() < f.cfg.FailureRate {
		return "", ErrSimulatedStartFailure
	}
	if f.cfg.StartDelay > 0 {
		t := time.NewTimer(f.cfg.StartDelay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return fmt.Sprintf("fake://%s/replica-%d", m.Name, r.ID), nil
}

func (f *Fake) Owns(endpoint string) bool { return strings.HasPrefix(endpoint, "fake://") }

func (f *Fake) Stop(ctx context.Context, m *model.Model, r *model.Replica) error {
	return ctx.Err()
}
