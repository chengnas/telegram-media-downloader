package app

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthReportsRealChecks(t *testing.T) {
	_, srv := socketTestApp(t)
	resp, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("health status = %d", resp.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body["ok"] != true || body["service"] != "tgdl-server" {
		t.Fatalf("health body = %v", body)
	}
	checks, ok := body["checks"].(map[string]any)
	if !ok {
		t.Fatalf("health checks = %v", body["checks"])
	}
	for _, name := range []string{"database", "engine", "downloadsDir"} {
		check, ok := checks[name].(map[string]any)
		if !ok || check["ok"] != true {
			t.Fatalf("health check %s = %v", name, checks[name])
		}
	}
}

func TestHealthFailsWhenDatabaseClosed(t *testing.T) {
	a, _ := socketTestApp(t)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	a.handleHealth(w, httptest.NewRequest("GET", "/health", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("health after close = %d, body %s", w.Code, w.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["ok"] != false {
		t.Fatalf("health body = %v", body)
	}
}
