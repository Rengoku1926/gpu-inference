package database

import (
	"context"
	"io/fs"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/tern/v2/migrate"
)

// Models created before scaling settings existed keep the replica count
// they had. Runs against TEST_DATABASE_URL in a scratch schema.
func TestScalingBackfill(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	for _, q := range []string{`DROP SCHEMA IF EXISTS migration_test CASCADE`, `CREATE SCHEMA migration_test`} {
		if _, err := admin.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	defer admin.Exec(ctx, `DROP SCHEMA IF EXISTS migration_test CASCADE`)

	// A startup parameter, not SET: tern runs RESET ALL after each
	// migration, which would send a SET search_path back to public.
	cfg, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = "migration_test"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)

	m, err := migrate.NewMigrator(ctx, conn, "schema_version")
	if err != nil {
		t.Fatal(err)
	}
	files, _ := fs.Sub(migrationFiles, "migrations")
	if err := m.LoadMigrations(files); err != nil {
		t.Fatal(err)
	}
	if err := m.MigrateTo(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO models (name, image, hf_repo, desired_replicas) VALUES ('two', 'i', 'r', 2), ('off', 'i', 'r', 0)`); err != nil {
		t.Fatal(err)
	}
	if err := m.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	want := map[string][5]int{"two": {2, 2, 0, 300, 8}, "off": {0, 1, 0, 300, 8}}
	rows, err := conn.Query(ctx, `SELECT name, min_replicas, max_replicas, buffer_replicas, idle_timeout_seconds, max_concurrency FROM models`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var name string
		var got [5]int
		if err := rows.Scan(&name, &got[0], &got[1], &got[2], &got[3], &got[4]); err != nil {
			t.Fatal(err)
		}
		if got != want[name] {
			t.Errorf("%s: min/max/buffer/idle/concurrency = %v, want %v", name, got, want[name])
		}
		seen++
	}
	if seen != 2 {
		t.Fatalf("saw %d models", seen)
	}
	if _, err := conn.Exec(ctx, `UPDATE models SET min_replicas = 3 WHERE name = 'two'`); err == nil {
		t.Fatal("min above max was accepted")
	}
}
