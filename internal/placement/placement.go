// Package placement decides which node a replica runs on. It is pure: the
// reconciler gathers the state and applies the decisions.
package placement

import (
	"slices"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// AnyModel in a node's model list means it can serve every model (the fake
// runtime).
const AnyModel = "*"

// Node is what placement needs to know about one node.
type Node struct {
	ID     int64
	Name   string
	Slots  int
	Models []string
	Used   int            // slots taken by placed replicas
	Hosts  map[int64]bool // model IDs it already has a replica of
}

// Pick returns the node for a replica of m, or false when none fits.
//
//   - The node's server must serve the model, and it needs a free slot.
//   - Never two replicas of a model on one node: they would share one
//     server, so the second adds no capacity and dies with the first.
//   - Of the rest, the emptiest node wins, which spreads load.
func Pick(nodes []*Node, m *model.Model) (*Node, bool) {
	var best *Node
	for _, n := range nodes {
		if n.Used >= n.Slots || n.Hosts[m.ID] || !(slices.Contains(n.Models, m.HFRepo) || slices.Contains(n.Models, AnyModel)) {
			continue
		}
		if best == nil || n.Slots-n.Used > best.Slots-best.Used ||
			(n.Slots-n.Used == best.Slots-best.Used && n.Name < best.Name) {
			best = n
		}
	}
	return best, best != nil
}

// Take records that n now hosts a replica of the model.
func (n *Node) Take(modelID int64) {
	n.Used++
	if n.Hosts == nil {
		n.Hosts = map[int64]bool{}
	}
	n.Hosts[modelID] = true
}
