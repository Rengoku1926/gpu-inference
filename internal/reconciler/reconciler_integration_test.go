package reconciler

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/database"
	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/repository"
	"github.com/Rengoku1926/gpu-inference/internal/service"
)

// These tests run whole reconcile ticks against a real Postgres, with
// simulated agents heartbeating through the real NodeService. They are
// skipped unless TEST_DATABASE_URL is set. They use their own schema so they
// can run alongside the repository tests (go test runs packages in parallel).
type env struct {
	t        *testing.T
	ctx      context.Context
	pool     *pgxpool.Pool
	models   *repository.ModelRepository
	replicas *repository.ReplicaRepository
	jobs     *repository.JobRepository
	nodes    *service.NodeService
	rec      *Reconciler
	started  *observer
}

type observer struct {
	mu    sync.Mutex
	ready []int64
}

func (o *observer) ReplicaReady(rep *model.Replica, _ int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ready = append(o.ready, rep.ID)
}

func setup(t *testing.T) *env {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS reconciler_test`); err != nil {
		t.Fatal(err)
	}

	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	// A startup parameter, not SET: tern runs RESET ALL after each
	// migration, which would send a SET search_path back to public.
	cfg.ConnConfig.RuntimeParams["search_path"] = "reconciler_test"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := database.Migrate(ctx, pool, zerolog.Nop()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE nodes, jobs, replicas, models RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}

	e := &env{t: t, ctx: ctx, pool: pool, started: &observer{},
		models: repository.NewModelRepository(pool), replicas: repository.NewReplicaRepository(pool), jobs: repository.NewJobRepository(pool)}
	nodeRepo := repository.NewNodeRepository(pool)
	e.nodes = service.NewNodeService(nodeRepo, e.replicas, 30*time.Second, e.started, zerolog.Nop())
	e.rec = New(Config{Interval: time.Second, NodeTimeout: 10 * time.Second, StartTimeout: time.Minute},
		pool, e.models, e.replicas, nodeRepo, zerolog.Nop())
	e.rec.leaderSince = time.Now().Add(-time.Hour) // long-standing leader, unless a test says otherwise
	return e
}

func ptr(v int) *int { return &v }

func (e *env) model(repo string, min, max, buffer, idleSecs int) *model.Model {
	e.t.Helper()
	m, err := e.models.Create(e.ctx, model.CreateModelInput{Name: strings.ReplaceAll(repo, "/", "-"), Image: "img", HFRepo: repo,
		Scaling: model.Scaling{MinReplicas: ptr(min), MaxReplicas: ptr(max), BufferReplicas: ptr(buffer), IdleTimeoutSecs: ptr(idleSecs), MaxConcurrency: ptr(8)}})
	if err != nil {
		e.t.Fatal(err)
	}
	return m
}

func (e *env) tick() {
	e.t.Helper()
	if err := e.rec.Tick(e.ctx); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(e.ctx, sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

// beat sends a heartbeat for node name (endpoint http://name:1, serving
// every model) and returns its assignments.
func (e *env) beat(name string, slots int, reports ...model.ReplicaReport) []model.Assignment {
	e.t.Helper()
	return e.heartbeat(model.Heartbeat{Name: name, Endpoint: "http://" + name + ":1", Slots: slots, Models: []string{"*"}, Replicas: reports})
}

func (e *env) heartbeat(hb model.Heartbeat) []model.Assignment {
	e.t.Helper()
	if hb.Replicas == nil {
		hb.Replicas = []model.ReplicaReport{}
	}
	reply, err := e.nodes.Heartbeat(e.ctx, hb)
	if err != nil {
		e.t.Fatal(err)
	}
	return reply.Assignments
}

func ready(ids ...int64) []model.ReplicaReport {
	var out []model.ReplicaReport
	for _, id := range ids {
		out = append(out, model.ReplicaReport{ReplicaID: id, State: model.ReplicaStateReady})
	}
	return out
}

// all returns a model's replicas, oldest first.
func (e *env) all(m *model.Model) []*model.Replica {
	e.t.Helper()
	reps, err := e.replicas.ListByModel(e.ctx, m.ID, false)
	if err != nil {
		e.t.Fatal(err)
	}
	return reps
}

func (e *env) active(m *model.Model) []*model.Replica {
	e.t.Helper()
	reps, err := e.replicas.ListByModel(e.ctx, m.ID, true)
	if err != nil {
		e.t.Fatal(err)
	}
	return reps
}

func (e *env) nodeOf(rep *model.Replica) string {
	e.t.Helper()
	if rep.NodeID == nil {
		return ""
	}
	var name string
	if err := e.pool.QueryRow(e.ctx, `SELECT name FROM nodes WHERE id = $1`, *rep.NodeID).Scan(&name); err != nil {
		e.t.Fatal(err)
	}
	return name
}

func statuses(reps []*model.Replica) string {
	var s []string
	for _, r := range reps {
		s = append(s, string(r.Status))
	}
	return strings.Join(s, ",")
}

func TestPlacementRespectsSlotsModelsAndAntiAffinity(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 3, 3, 0, 300)
	e.heartbeat(model.Heartbeat{Name: "a", Endpoint: "http://a:1", Slots: 1, Models: []string{"*"}})
	e.heartbeat(model.Heartbeat{Name: "b", Endpoint: "http://b:1", Slots: 2, Models: []string{"org/repo"}})
	e.heartbeat(model.Heartbeat{Name: "c", Endpoint: "http://c:1", Slots: 4, Models: []string{"other/repo"}})
	e.tick()

	on := map[string]int{}
	for _, r := range e.all(m) {
		on[e.nodeOf(r)]++
	}
	// One each on a and b; a third would need a second slot on b (anti-
	// affinity says no) or node c (doesn't have the model), so it waits.
	if on["a"] != 1 || on["b"] != 1 || on[""] != 1 || on["c"] != 0 {
		t.Fatalf("placement %v", on)
	}
	if got := e.beat("c", 4); len(got) != 0 {
		t.Fatalf("node c was assigned %v", got)
	}
}

func TestReplicaBecomesReadyThroughHeartbeat(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 1, 1, 0, 300)
	e.beat("a", 1)
	e.tick()
	got := e.beat("a", 1)
	if len(got) != 1 || got[0].Model != "org/repo" || got[0].Action != model.ActionRun {
		t.Fatalf("assignments %+v", got)
	}
	id := got[0].ReplicaID
	// A node can't mark another node's replica ready.
	e.beat("b", 1, ready(id)...)
	if rep := e.all(m)[0]; rep.Status != model.ReplicaStatusStarting {
		t.Fatalf("node b made a's replica %s", rep.Status)
	}
	e.beat("a", 1, ready(id)...)
	e.beat("a", 1, ready(id)...) // repeated reports change nothing

	rep := e.all(m)[0]
	if rep.Status != model.ReplicaStatusReady || rep.Endpoint == nil || *rep.Endpoint != "http://a:1" || rep.ReadyAt == nil {
		t.Fatalf("replica %+v", rep)
	}
	if len(e.started.ready) != 1 {
		t.Fatalf("start observed %d times", len(e.started.ready))
	}
}

func TestLostNodeIsReplacedAtOnce(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 1, 1, 0, 300)
	e.beat("a", 1)
	e.beat("b", 1)
	e.tick()
	first := e.all(m)[0]
	from := e.nodeOf(first)
	e.beat(from, 1, ready(first.ID)...)

	e.exec(`UPDATE nodes SET last_heartbeat_at = now() - interval '1 minute' WHERE name = $1`, from)
	e.tick()

	reps := e.all(m)
	if len(reps) != 2 || reps[0].Status != model.ReplicaStatusFailed || !strings.Contains(*reps[0].LastError, "node lost") {
		t.Fatalf("replicas %s", statuses(reps))
	}
	if reps[1].Status != model.ReplicaStatusStarting || e.nodeOf(reps[1]) == from {
		t.Fatalf("replacement is %s on %q", reps[1].Status, e.nodeOf(reps[1]))
	}
	var status string
	if err := e.pool.QueryRow(e.ctx, `SELECT status FROM nodes WHERE name = $1`, from).Scan(&status); err != nil || status != "lost" {
		t.Fatalf("node %s is %q (%v)", from, status, err)
	}
	// It comes back as a fresh node with no assignments.
	if got := e.beat(from, 1); len(got) != 0 {
		t.Fatalf("returning node got %+v", got)
	}
}

// A control plane that was down heard no heartbeats; that silence is its
// own fault. Restarting it must not fail every healthy replica.
func TestNewLeaderWaitsBeforeJudgingSilence(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 1, 1, 0, 300)
	e.beat("a", 1)
	e.tick()
	e.beat("a", 1, ready(e.all(m)[0].ID)...)
	e.exec(`UPDATE nodes SET last_heartbeat_at = now() - interval '1 minute'`) // the outage

	e.rec.leaderSince = time.Time{} // the restarted instance becomes leader now
	e.tick()
	if rep := e.all(m)[0]; rep.Status != model.ReplicaStatusReady {
		t.Fatalf("replica %s right after a restart", rep.Status)
	}
	// The agent checks in, and everything carries on.
	e.beat("a", 1, ready(e.all(m)[0].ID)...)
	e.rec.now = func() time.Time { return time.Now().Add(time.Minute) }
	e.tick()
	if rep := e.all(m)[0]; rep.Status != model.ReplicaStatusReady {
		t.Fatalf("replica %s after the agent checked in", rep.Status)
	}
	// A node that really is gone is still caught, one timeout later.
	e.exec(`UPDATE nodes SET last_heartbeat_at = now() - interval '1 minute'`)
	e.tick()
	if rep := e.all(m)[0]; rep.Status != model.ReplicaStatusFailed {
		t.Fatalf("replica %s on a silent node", rep.Status)
	}
}

func TestStartTimeoutBacksOffRetries(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 1, 1, 0, 300)
	e.beat("a", 1)
	e.tick()
	e.exec(`UPDATE replicas SET assigned_at = now() - interval '2 minutes'`)
	e.tick()
	if reps := e.all(m); len(reps) != 1 || reps[0].Status != model.ReplicaStatusFailed || *reps[0].LastError != "did not become ready in time" {
		t.Fatalf("replicas %s", statuses(reps))
	}
	e.tick()
	if n := len(e.active(m)); n != 0 {
		t.Fatalf("retried at once: %d active", n)
	}
	e.rec.now = func() time.Time { return time.Now().Add(time.Minute) }
	e.tick()
	if reps := e.active(m); len(reps) != 1 || reps[0].Status != model.ReplicaStatusStarting {
		t.Fatalf("not retried after the backoff: %s", statuses(reps))
	}
}

func TestAgentReportedFailure(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 1, 1, 0, 300)
	e.beat("a", 1)
	e.tick()
	id := e.all(m)[0].ID
	e.beat("a", 1, model.ReplicaReport{ReplicaID: id, State: model.ReplicaStateFailed, Error: "out of memory"})
	if rep := e.all(m)[0]; rep.Status != model.ReplicaStatusFailed || *rep.LastError != "agent: out of memory" {
		t.Fatalf("replica %s: %v", rep.Status, rep.LastError)
	}
}

func TestScaleToZeroAndWake(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 0, 1, 0, 60)
	e.beat("a", 1)
	e.tick()
	if n := len(e.all(m)); n != 0 {
		t.Fatalf("%d replicas for an idle model", n)
	}

	if err := e.models.Touch(e.ctx, m.ID, time.Now()); err != nil { // a request arrives
		t.Fatal(err)
	}
	e.tick()
	id := e.all(m)[0].ID
	e.beat("a", 1, ready(id)...)

	e.rec.now = func() time.Time { return time.Now().Add(2 * time.Minute) } // idle past the timeout
	e.tick()
	if rep := e.all(m)[0]; rep.Status != model.ReplicaStatusDraining {
		t.Fatalf("idle replica is %s", rep.Status)
	}
	// In-flight requests get the drain grace; then the agent is told to stop.
	if got := e.beat("a", 1, ready(id)...); len(got) != 1 || got[0].Action != model.ActionDrain {
		t.Fatalf("assignments while draining %+v", got)
	}
	e.exec(`UPDATE replicas SET updated_at = now() - interval '1 minute'`)
	if got := e.beat("a", 1, ready(id)...); len(got) != 0 {
		t.Fatalf("assignments after the grace %+v", got)
	}
	e.beat("a", 1) // the agent unloaded it
	if rep := e.all(m)[0]; rep.Status != model.ReplicaStatusStopped {
		t.Fatalf("replica is %s after the agent let go", rep.Status)
	}
}

func TestWarmBufferFollowsActivity(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 1, 3, 1, 60)
	e.beat("a", 4)
	e.beat("b", 4)
	e.beat("c", 4)
	e.beat("d", 4)
	e.tick()
	if n := len(e.active(m)); n != 1 {
		t.Fatalf("idle: %d replicas, want min 1", n)
	}
	if err := e.models.Touch(e.ctx, m.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	e.tick()
	if n := len(e.active(m)); n != 2 {
		t.Fatalf("active: %d replicas, want 1 + buffer 1", n)
	}

	// Queued jobs keep it active after the idle timeout.
	e.rec.now = func() time.Time { return time.Now().Add(time.Hour) }
	if _, _, err := e.jobs.Create(e.ctx, m.ID, []byte(`{}`), "", 1); err != nil {
		t.Fatal(err)
	}
	e.tick()
	if n := len(e.active(m)); n != 2 {
		t.Fatalf("with queued jobs: %d replicas", n)
	}
	e.exec(`DELETE FROM jobs`)
	e.tick()
	if n := len(e.active(m)); n != 1 {
		t.Fatalf("idle again: %d active (%s)", n, statuses(e.all(m)))
	}

	// The buffer never goes past max.
	e.exec(`UPDATE models SET buffer_replicas = 10`)
	e.rec.now = time.Now
	e.tick()
	if n := len(e.active(m)); n != 3 {
		t.Fatalf("buffer 10, max 3: %d replicas", n)
	}
}

func TestNodeLeavingFailsItsReplicas(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 1, 1, 0, 300)
	e.beat("a", 1)
	e.tick()
	id := e.all(m)[0].ID
	e.beat("a", 1, ready(id)...)
	if got := e.heartbeat(model.Heartbeat{Name: "a", Endpoint: "http://a:1", Slots: 1, Models: []string{"*"}, Leaving: true}); len(got) != 0 {
		t.Fatalf("leaving node got %+v", got)
	}
	if rep := e.all(m)[0]; rep.Status != model.ReplicaStatusFailed {
		t.Fatalf("replica is %s", rep.Status)
	}
	e.tick() // no node left: the replacement waits, without a start backoff
	if reps := e.active(m); len(reps) != 1 || reps[0].Status != model.ReplicaStatusPending {
		t.Fatalf("replacement %s", statuses(reps))
	}
}

func TestEndpointChangeRestartsReplicas(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 1, 1, 0, 300)
	e.beat("a", 1)
	e.tick()
	id := e.all(m)[0].ID
	e.beat("a", 1, ready(id)...)
	e.heartbeat(model.Heartbeat{Name: "a", Endpoint: "http://a:2", Slots: 1, Models: []string{"*"}, Replicas: ready(id)})
	if rep := e.all(m)[0]; rep.Status != model.ReplicaStatusFailed || !strings.Contains(*rep.LastError, "endpoint") {
		t.Fatalf("replica %s", rep.Status)
	}
}

func TestOnlyOneLeaderTicks(t *testing.T) {
	e := setup(t)
	m := e.model("org/repo", 1, 1, 0, 300)
	conn, err := e.pool.Acquire(e.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(e.ctx, `SELECT pg_advisory_lock($1)`, leaderLockID); err != nil {
		t.Fatal(err)
	}
	e.tick()
	if n := len(e.all(m)); n != 0 {
		t.Fatalf("a follower created %d replicas", n)
	}
	if _, err := conn.Exec(e.ctx, `SELECT pg_advisory_unlock($1)`, leaderLockID); err != nil {
		t.Fatal(err)
	}
	e.tick()
	if n := len(e.all(m)); n != 1 {
		t.Fatalf("leader created %d replicas", n)
	}
}
