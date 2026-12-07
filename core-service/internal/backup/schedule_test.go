package backup

import (
	"testing"
	"time"
)

func TestCronMatchesBoundaries(t *testing.T) {
	at := func(year int, month time.Month, day, hour, minute int) time.Time {
		return time.Date(year, month, day, hour, minute, 0, 0, time.UTC)
	}
	// 2026-12-07 is a Monday, 2026-12-06 a Sunday, 2026-12-15 a Tuesday.
	for _, tc := range []struct {
		expr string
		when time.Time
		want bool
	}{
		{"*/15 * * * *", at(2026, 12, 7, 0, 0), true},
		{"*/15 * * * *", at(2026, 12, 7, 0, 14), false},
		{"*/15 * * * *", at(2026, 12, 7, 0, 15), true},
		{"*/15 * * * *", at(2026, 12, 7, 0, 45), true},
		{"*/15 * * * *", at(2026, 12, 7, 0, 59), false},
		{"0 9-17 * * *", at(2026, 12, 7, 8, 0), false},
		{"0 9-17 * * *", at(2026, 12, 7, 9, 0), true},
		{"0 9-17 * * *", at(2026, 12, 7, 17, 0), true},
		{"0 9-17 * * *", at(2026, 12, 7, 18, 0), false},
		{"0,30 * * * *", at(2026, 12, 7, 0, 0), true},
		{"0,30 * * * *", at(2026, 12, 7, 0, 15), false},
		{"0,30 * * * *", at(2026, 12, 7, 0, 30), true},
		{"0 0-23/2 * * *", at(2026, 12, 7, 2, 0), true},
		{"0 0-23/2 * * *", at(2026, 12, 7, 3, 0), false},
		{"0 0 1 1 *", at(2027, 1, 1, 0, 0), true},
		{"0 0 1 1 *", at(2026, 12, 1, 0, 0), false},
		{"0 0 * * 0", at(2026, 12, 6, 0, 0), true},  // Sunday
		{"0 0 * * 0", at(2026, 12, 7, 0, 0), false}, // Monday
		// Day-of-month and weekday follow cron OR semantics when both
		// are restricted: the 15th OR a Monday.
		{"0 0 15 * 1", at(2026, 12, 7, 0, 0), true},  // Monday, not the 15th
		{"0 0 15 * 1", at(2026, 12, 15, 0, 0), true}, // the 15th, a Tuesday
		{"0 0 15 * 1", at(2026, 12, 8, 0, 0), false},
		// One side unrestricted keeps AND semantics.
		{"0 0 15 * *", at(2026, 12, 7, 0, 0), false},
		{"0 0 15 * *", at(2026, 12, 15, 0, 0), true},
		{"0 0 * * 1", at(2026, 12, 7, 0, 0), true},
		{"0 0 * * 1", at(2026, 12, 8, 0, 0), false},
	} {
		got, err := cronMatches(tc.expr, tc.when)
		if err != nil {
			t.Fatalf("cronMatches(%q, %v) error: %v", tc.expr, tc.when, err)
		}
		if got != tc.want {
			t.Errorf("cronMatches(%q, %v) = %v, want %v", tc.expr, tc.when, got, tc.want)
		}
	}
}

func TestCronMatchesRejectsInvalidExpressions(t *testing.T) {
	for _, expr := range []string{
		"", "0 0 * *", "0 0 * * * *", // wrong field count
		"*/0 * * * *", "*/61 * * * *", // bad steps
		"61 * * * *", "0 24 * * *", "0 0 32 * *", "0 0 * 13 *", "0 0 * * 7", // out of range
		"a * * * *", "*/x * * * *", "0-5-9 * * * *", "0/1/2 * * * *", // malformed
		"0 9-8 * * *", // inverted range
	} {
		if _, err := cronMatches(expr, time.Now()); err == nil {
			t.Errorf("cronMatches(%q) accepted an invalid expression", expr)
		}
		if err := validateCron(expr); err == nil {
			t.Errorf("validateCron(%q) accepted an invalid expression", expr)
		}
	}
	if err := validateCron("*/15 9-17 * * 1-5"); err != nil {
		t.Fatalf("validateCron rejected a valid expression: %v", err)
	}
}

func TestScheduleAtRunsOncePerMinute(t *testing.T) {
	m, db, dir := fixtureManager(t, nil)
	id := addLocal(t, m, dir, "snapshot")
	countJobs := func() int {
		t.Helper()
		var n int
		if err := db.Reader.QueryRow(`SELECT COUNT(*) FROM backup_jobs WHERE destination_id=?`, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	now := time.Now().Truncate(time.Minute)
	m.scheduleAt(now)
	if got := countJobs(); got != 1 {
		t.Fatalf("jobs after first schedule = %d, want 1", got)
	}
	// Same minute again: last_scheduled_minute dedupes, no second job.
	m.scheduleAt(now.Add(15 * time.Second))
	if got := countJobs(); got != 1 {
		t.Fatalf("jobs after a repeat in the same minute = %d, want 1", got)
	}
	// Next minute with the first job still pending: the pending-job guard
	// holds, still no second job.
	m.scheduleAt(now.Add(time.Minute))
	if got := countJobs(); got != 1 {
		t.Fatalf("jobs with one still pending = %d, want 1", got)
	}
	// Once the first job finishes, the next minute queues another.
	if _, err := db.Writer.Exec(`UPDATE backup_jobs SET status='done' WHERE destination_id=?`, id); err != nil {
		t.Fatal(err)
	}
	m.scheduleAt(now.Add(2 * time.Minute))
	if got := countJobs(); got != 2 {
		t.Fatalf("jobs after the first finished = %d, want 2", got)
	}
}
