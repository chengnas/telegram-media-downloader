package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLogRingKeepsNewestLines(t *testing.T) {
	a := &App{}
	for i := 1; i <= logRingCapacity+5; i++ {
		a.recordLogAt("backup", "info", "line", int64(i))
	}
	logs := a.recentLogs(logRingCapacity)
	if len(logs) != logRingCapacity {
		t.Fatalf("recentLogs = %d lines, want %d", len(logs), logRingCapacity)
	}
	if logs[0].TS != 6 || logs[len(logs)-1].TS != int64(logRingCapacity+5) {
		t.Fatalf("ring kept ts %d..%d, want 6..%d", logs[0].TS, logs[len(logs)-1].TS, logRingCapacity+5)
	}
	if got := a.recentLogs(2); len(got) != 2 || got[0].TS != int64(logRingCapacity+4) {
		t.Fatalf("recentLogs(2) = %+v", got)
	}
	if got := a.recentLogs(0); len(got) != 200 {
		t.Fatalf("recentLogs(0) = %d lines, want the 200-line default", len(got))
	}
}

func TestLogRecentEndpointServesBufferedLines(t *testing.T) {
	a, _ := socketTestApp(t)
	// The backup manager's Publish path feeds the ring, as does App.logf.
	a.backups.Log("info", "backup test line")
	a.logf("archive test line %d", 7)
	token, err := a.sessions.Create(context.Background(), "admin")
	if err != nil {
		t.Fatal(err)
	}
	get := func(query string) map[string]any {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/maintenance/logs/recent"+query, nil)
		req.AddCookie(&http.Cookie{Name: a.sessions.CookieName(), Value: token})
		rr := httptest.NewRecorder()
		a.Handler().ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("logs/recent%s = %d", query, rr.Code)
		}
		var body map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	body := get("?limit=200")
	if body["bufferSize"] != float64(logRingCapacity) {
		t.Fatalf("bufferSize = %v, want %d", body["bufferSize"], logRingCapacity)
	}
	logs, ok := body["logs"].([]any)
	if !ok || len(logs) != 2 {
		t.Fatalf("logs = %#v, want 2 lines", body["logs"])
	}
	first := logs[0].(map[string]any)
	second := logs[1].(map[string]any)
	if first["source"] != "backup" || first["msg"] != "backup test line" {
		t.Fatalf("first log = %#v", first)
	}
	if second["source"] != "app" || second["msg"] != "archive test line 7" {
		t.Fatalf("second log = %#v", second)
	}
	if body["total"] != float64(2) {
		t.Fatalf("total = %v, want 2", body["total"])
	}
	// limit=1 returns only the newest line, oldest-first order kept.
	body = get("?limit=1")
	logs = body["logs"].([]any)
	if len(logs) != 1 || logs[0].(map[string]any)["msg"] != "archive test line 7" {
		t.Fatalf("limit=1 logs = %#v", body["logs"])
	}
}
