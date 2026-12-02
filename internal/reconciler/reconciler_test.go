package reconciler

import (
	"testing"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

func TestScaleDownStopsColdReplicasFirst(t *testing.T) {
	rs := []*model.Replica{
		{ID: 1, Status: model.ReplicaStatusReady},
		{ID: 2, Status: model.ReplicaStatusReady},
		{ID: 3, Status: model.ReplicaStatusStarting},
		{ID: 4, Status: model.ReplicaStatusPending},
	}
	var got []int64
	for _, r := range pickForScaleDown(rs, 3) {
		got = append(got, r.ID)
	}
	// Not ready yet (newest first), then the newest ready; the oldest survives.
	if len(got) != 3 || got[0] != 4 || got[1] != 3 || got[2] != 2 {
		t.Fatalf("picked %v", got)
	}
	if len(pickForScaleDown(rs, 10)) != 4 {
		t.Fatal("asked for more than exist")
	}
}
