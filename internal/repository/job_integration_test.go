package repository_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/database"
	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/repository"
)

// These tests need a real Postgres. They are skipped unless
// TEST_DATABASE_URL is set (make test-integration sets it), and they wipe
// the tables in that database, so never point it at real data.
func setup(t *testing.T) (*pgxpool.Pool, *repository.JobRepository, *model.Model) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()

	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	if err := database.Migrate(ctx, pool, zerolog.Nop()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE jobs, replicas, models RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}

	m, err := repository.NewModelRepository(pool).Create(ctx, model.CreateModelInput{
		Name: "test-model", Image: "img", HFRepo: "org/repo", Scaling: model.Scaling{
			MinReplicas: ptr(0), MaxReplicas: ptr(0), BufferReplicas: ptr(0), IdleTimeoutSecs: ptr(300), MaxConcurrency: ptr(4),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return pool, repository.NewJobRepository(pool), m
}

func enqueue(t *testing.T, jobs *repository.JobRepository, modelID int64, maxAttempts int) *model.Job {
	t.Helper()
	j, _, err := jobs.Create(context.Background(), modelID, []byte(`{"prompt":"hi","max_tokens":1}`), "", maxAttempts)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestClaimNeverHandsOutTheSameJobTwice(t *testing.T) {
	_, jobs, m := setup(t)
	ctx := context.Background()

	const total, workers = 300, 16
	for range total {
		enqueue(t, jobs, m.ID, 3)
	}

	var mu sync.Mutex
	claimedBy := map[int64]string{}
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			id := fmt.Sprintf("worker-%d", w)
			for {
				j, err := jobs.Claim(ctx, id)
				if err != nil {
					t.Error(err)
					return
				}
				if j == nil {
					return
				}
				mu.Lock()
				if prev, dup := claimedBy[j.ID]; dup {
					t.Errorf("job %d claimed by both %s and %s", j.ID, prev, id)
				}
				claimedBy[j.ID] = id
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	if len(claimedBy) != total {
		t.Fatalf("claimed %d jobs, want %d", len(claimedBy), total)
	}
}

func TestCreateIsIdempotentPerKey(t *testing.T) {
	_, jobs, m := setup(t)
	ctx := context.Background()

	first, created, err := jobs.Create(ctx, m.ID, []byte(`{"prompt":"a"}`), "key-1", 3)
	if err != nil || !created {
		t.Fatalf("first create: created=%v err=%v", created, err)
	}
	again, created, err := jobs.Create(ctx, m.ID, []byte(`{"prompt":"different"}`), "key-1", 3)
	if err != nil || created || again.ID != first.ID {
		t.Fatalf("repeat create: created=%v id=%d (want %d) err=%v", created, again.ID, first.ID, err)
	}
}

func TestFailRetriesUntilMaxAttempts(t *testing.T) {
	_, jobs, m := setup(t)
	ctx := context.Background()
	enqueue(t, jobs, m.ID, 2)

	j, _ := jobs.Claim(ctx, "w1")
	status, err := jobs.Fail(ctx, j.ID, "w1", "first failure", time.Hour)
	if err != nil || status != model.JobStatusQueued {
		t.Fatalf("first fail: status=%s err=%v", status, err)
	}
	if again, _ := jobs.Claim(ctx, "w1"); again != nil {
		t.Fatal("job claimable before its backoff elapsed")
	}

	// Make it runnable now and fail the last attempt.
	if _, err := jobsPool(t).Exec(ctx, `UPDATE jobs SET run_after = now() WHERE id = $1`, j.ID); err != nil {
		t.Fatal(err)
	}
	j, _ = jobs.Claim(ctx, "w1")
	if j == nil || j.Attempts != 2 {
		t.Fatalf("second claim: %+v", j)
	}
	status, err = jobs.Fail(ctx, j.ID, "w1", "second failure", 0)
	if err != nil || status != model.JobStatusFailed {
		t.Fatalf("final fail: status=%s err=%v", status, err)
	}

	got, _ := jobs.GetByID(ctx, j.ID)
	if got.LastError == nil || *got.LastError != "second failure" || got.FinishedAt == nil {
		t.Fatalf("failed job not recorded properly: %+v", got)
	}
}

func TestOnlyTheOwnerCanFinishAJob(t *testing.T) {
	_, jobs, m := setup(t)
	ctx := context.Background()
	enqueue(t, jobs, m.ID, 3)

	j, _ := jobs.Claim(ctx, "owner")
	if err := jobs.Complete(ctx, j.ID, "intruder", []byte(`{}`)); !errors.Is(err, errs.ErrLeaseLost) {
		t.Fatalf("intruder complete: want ErrLeaseLost, got %v", err)
	}
	if err := jobs.Complete(ctx, j.ID, "owner", []byte(`{"text":"ok"}`)); err != nil {
		t.Fatalf("owner complete: %v", err)
	}
}

func TestExpiredLeasesAreRequeuedAndOldOwnerIsFenced(t *testing.T) {
	_, jobs, m := setup(t)
	ctx := context.Background()
	enqueue(t, jobs, m.ID, 3)

	j, _ := jobs.Claim(ctx, "dead-worker")
	if _, err := jobsPool(t).Exec(ctx, `UPDATE jobs SET locked_at = now() - interval '1 minute' WHERE id = $1`, j.ID); err != nil {
		t.Fatal(err)
	}

	requeued, failed, err := jobs.RequeueExpired(ctx, 30*time.Second)
	if err != nil || requeued != 1 || failed != 0 {
		t.Fatalf("requeued=%d failed=%d err=%v", requeued, failed, err)
	}
	if err := jobs.Complete(ctx, j.ID, "dead-worker", []byte(`{}`)); !errors.Is(err, errs.ErrLeaseLost) {
		t.Fatalf("stale owner complete: want ErrLeaseLost, got %v", err)
	}
	if next, _ := jobs.Claim(ctx, "new-worker"); next == nil || next.ID != j.ID {
		t.Fatal("requeued job was not claimable again")
	}
}

// A job put back because the model was overloaded keeps its attempt and
// can't be claimed again until the delay is over.
func TestReleaseKeepsTheAttemptAndDelays(t *testing.T) {
	_, jobs, m := setup(t)
	ctx := context.Background()
	enqueue(t, jobs, m.ID, 3)

	j, _ := jobs.Claim(ctx, "w1")
	if err := jobs.Release(ctx, j.ID, "w1", time.Hour); err != nil {
		t.Fatal(err)
	}
	if next, _ := jobs.Claim(ctx, "w2"); next != nil {
		t.Fatal("claimed before the delay was over")
	}
	got, _ := jobs.GetByID(ctx, j.ID)
	if got.Attempts != 0 || got.Status != model.JobStatusQueued {
		t.Fatalf("attempts %d status %s, want 0 and queued", got.Attempts, got.Status)
	}
	if err := jobs.Release(ctx, j.ID, "w1", 0); !errors.Is(err, errs.ErrLeaseLost) {
		t.Fatalf("releasing a job it no longer holds: want ErrLeaseLost, got %v", err)
	}
}

func TestMaxConcurrencyIsStoredAndUpdated(t *testing.T) {
	pool, _, m := setup(t)
	ctx := context.Background()
	models := repository.NewModelRepository(pool)
	if m.MaxConcurrency != 4 {
		t.Fatalf("created with %d, want 4", m.MaxConcurrency)
	}
	got, err := models.UpdateScaling(ctx, m.Name, model.Scaling{MaxConcurrency: ptr(64)})
	if err != nil || got.MaxConcurrency != 64 {
		t.Fatalf("update: %v, max_concurrency %d", err, got.MaxConcurrency)
	}
	got, err = models.UpdateScaling(ctx, m.Name, model.Scaling{BufferReplicas: ptr(1)})
	if err != nil || got.MaxConcurrency != 64 {
		t.Fatalf("updating another field changed it to %d (%v)", got.MaxConcurrency, err)
	}
	if _, err := models.UpdateScaling(ctx, m.Name, model.Scaling{MaxConcurrency: ptr(0)}); !errors.Is(err, errs.ErrValidation) {
		t.Fatalf("0 must be rejected by the database too, got %v", err)
	}
}

// jobsPool opens a second pool for test-only SQL tweaks.
func jobsPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func ptr(v int) *int { return &v }
