package engine

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/debrajrout/sutra/internal/store"
	"github.com/debrajrout/sutra/sdk/api"
)

func openScheduleTestEngine(t *testing.T) *Engine {
	t.Helper()
	base := os.Getenv("SUTRA_TEST_DB")
	if base == "" {
		t.Skip("SUTRA_TEST_DB not set")
	}
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	const name = "sutra_test_engine_schedules"
	for _, q := range []string{`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`, `CREATE DATABASE ` + name} {
		if _, err := admin.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// In a key=value DSN the last value of a repeated key wins.
	db, err := store.Open(ctx, base+" dbname="+name, 5, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if _, err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return &Engine{DB: db, Log: slog.New(slog.DiscardHandler)}
}

func hourly(id string) api.Schedule {
	return api.Schedule{ID: id, Spec: api.ScheduleSpec{Interval: api.Duration(time.Hour)},
		Action: api.ScheduleAction{WorkflowType: "Report", Queue: "reports"}}
}

func TestSchedulesRejectUnusableActionsDB(t *testing.T) {
	e := openScheduleTestEngine(t)
	for _, change := range []func(*api.ScheduleAction){
		func(a *api.ScheduleAction) { a.ExecutionTimeout = api.Duration(-time.Second) },
		func(a *api.ScheduleAction) { a.RunTimeout = api.Duration(-time.Second) },
		func(a *api.ScheduleAction) { a.Priority = 3000000000 },
	} {
		s := hourly("unusable")
		change(&s.Action)
		var ee *Error
		if _, err := e.PutSchedule(t.Context(), "tenant", s, true); !errors.As(err, &ee) || ee.Code != CodeBadRequest {
			t.Fatalf("got %v, want BAD_REQUEST", err)
		}
	}
}

// One schedule that cannot start its run must not hold back the others, which can
// belong to other namespaces. Rows saved by an older server skip today's checks.
func TestBrokenScheduleDoesNotBlockOthersDB(t *testing.T) {
	e := openScheduleTestEngine(t)
	ctx := t.Context()
	broken := map[string]string{
		"negative-timeout": `{"run_timeout": "-1s"}`,
		"huge-priority":    `{"priority": 3000000000}`,
	}
	for id, patch := range broken {
		if _, err := e.PutSchedule(ctx, "tenant-a", hourly(id), true); err != nil {
			t.Fatal(err)
		}
		if _, err := e.DB.Pool.Exec(ctx, `UPDATE schedules SET action = action || $2::jsonb WHERE id = $1`, id, patch); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.PutSchedule(ctx, "tenant-b", hourly("healthy"), true); err != nil {
		t.Fatal(err)
	}
	// The broken ones are due first.
	if _, err := e.DB.Pool.Exec(ctx, `UPDATE schedules SET next_nominal_at = date_trunc('second', now()) - interval '1 minute',
		next_fire_at = now() - CASE WHEN id = 'healthy' THEN interval '1 second' ELSE interval '1 minute' END`); err != nil {
		t.Fatal(err)
	}
	fired, err := e.FireDueSchedules(ctx, 100)
	if err != nil {
		t.Fatalf("one broken schedule failed the whole pass: %v", err)
	}
	if fired != 1 {
		t.Fatalf("fired %d, want 1", fired)
	}
	for id := range broken {
		s, err := e.DB.GetSchedule(ctx, "tenant-a", id)
		if err != nil {
			t.Fatal(err)
		}
		if !s.Paused || !strings.HasPrefix(s.Note, "paused by Sutra: ") {
			t.Fatalf("%s: paused=%v note=%q", id, s.Paused, s.Note)
		}
	}
	var runs, events int
	if err := e.DB.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM runs), (SELECT count(*) FROM run_events)`).Scan(&runs, &events); err != nil {
		t.Fatal(err)
	}
	if runs != 1 || events != 1 {
		t.Fatalf("%d runs and %d events, want only the healthy schedule's", runs, events)
	}
}

func TestBrokenBackfillDoesNotBlockOthersDB(t *testing.T) {
	e := openScheduleTestEngine(t)
	ctx := t.Context()
	end := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	req := api.BackfillRequest{StartAt: end.Add(-2 * time.Hour), EndAt: end, MaxConcurrent: 5, RequestID: "r"}
	for _, x := range [][2]string{{"tenant-a", "broken"}, {"tenant-b", "healthy"}} {
		s := hourly(x[1])
		s.Spec = api.ScheduleSpec{Cron: "0 * * * *"}
		if _, err := e.PutSchedule(ctx, x[0], s, true); err != nil {
			t.Fatal(err)
		}
		if _, err := e.CreateBackfill(ctx, x[0], x[1], "test", req); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.DB.Pool.Exec(ctx, `UPDATE schedules SET action = action || '{"priority": 3000000000}' WHERE id = 'broken'`); err != nil {
		t.Fatal(err)
	}
	started, err := e.ProcessBackfills(ctx, 10)
	if err != nil {
		t.Fatalf("one broken backfill failed the whole pass: %v", err)
	}
	if started < 2 {
		t.Fatalf("started %d runs, want the healthy backfill's", started)
	}
	var status, note string
	var n int
	if err := e.DB.Pool.QueryRow(ctx, `SELECT status, note, started FROM schedule_backfills WHERE schedule_id = 'broken'`).Scan(&status, &note, &n); err != nil {
		t.Fatal(err)
	}
	if status != api.BackfillCanceled || note == "" || n != 0 {
		t.Fatalf("broken backfill: status %s, note %q, started %d", status, note, n)
	}
}
