package placement

import (
	"testing"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

func TestPick(t *testing.T) {
	m := &model.Model{ID: 1, HFRepo: "org/a"}
	nodes := func() []*Node {
		return []*Node{
			{ID: 1, Name: "full", Slots: 2, Used: 2, Models: []string{"org/a"}},
			{ID: 2, Name: "wrong-model", Slots: 8, Models: []string{"org/b"}},
			{ID: 3, Name: "has-it", Slots: 8, Models: []string{"org/a"}, Hosts: map[int64]bool{1: true}},
			{ID: 4, Name: "b-roomy", Slots: 4, Used: 1, Models: []string{"org/a"}},
			{ID: 5, Name: "a-roomy", Slots: 3, Models: []string{"org/a", "org/b"}},
			{ID: 6, Name: "tight", Slots: 4, Used: 3, Models: []string{"org/a"}},
		}
	}

	ns := nodes()
	n, ok := Pick(ns, m)
	if !ok || n.Name != "a-roomy" { // tie on 3 free slots, broken by name
		t.Fatalf("picked %v", n)
	}
	n.Take(m.ID)
	n, _ = Pick(ns, m)
	if n.Name != "b-roomy" {
		t.Fatalf("second replica on %s, want the other roomy node", n.Name)
	}
	n.Take(m.ID)
	n, _ = Pick(ns, m)
	if n.Name != "tight" {
		t.Fatalf("third replica on %s", n.Name)
	}
	n.Take(m.ID)
	if n, ok := Pick(ns, m); ok {
		t.Fatalf("fourth replica placed on %s, but every fitting node has one", n.Name)
	}

	if n, ok := Pick(nodes(), &model.Model{ID: 2, HFRepo: "org/c"}); ok {
		t.Fatalf("model nobody serves placed on %s", n.Name)
	}
}

func TestDesired(t *testing.T) {
	now := time.Now()
	recent, old := now.Add(-time.Minute), now.Add(-time.Hour)
	m := func(minR, maxR, buffer int, last *time.Time) *model.Model {
		return &model.Model{MinReplicas: minR, MaxReplicas: maxR, BufferReplicas: buffer, IdleTimeoutSecs: 300, LastActiveAt: last}
	}
	for name, tc := range map[string]struct {
		m    *model.Model
		jobs bool
		want int
	}{
		"never used":          {m(0, 3, 0, nil), false, 0},
		"idle scales to zero": {m(0, 3, 0, &old), false, 0},
		"active wakes":        {m(0, 3, 0, &recent), false, 1},
		"jobs wake":           {m(0, 3, 0, &old), true, 1},
		"buffer when active":  {m(0, 3, 1, &recent), false, 2},
		"no buffer when idle": {m(0, 3, 1, &old), false, 0},
		"min kept when idle":  {m(2, 3, 1, &old), false, 2},
		"min plus buffer":     {m(2, 5, 1, &recent), false, 3},
		"capped by max":       {m(2, 2, 4, &recent), false, 2},
		"disabled":            {m(0, 0, 1, &recent), true, 0},
	} {
		if got := Desired(tc.m, tc.jobs, now); got != tc.want {
			t.Errorf("%s: got %d, want %d", name, got, tc.want)
		}
	}
}
