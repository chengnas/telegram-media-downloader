package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/botnick/telegram-media-downloader/core-service/internal/download"
	"github.com/botnick/telegram-media-downloader/core-service/internal/engine"
)

func historyReceiptTestApp(t *testing.T) (*App, string) {
	t.Helper()
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	token, err := a.sessions.Create(context.Background(), "admin")
	if err != nil {
		t.Fatal(err)
	}
	return a, token
}

func receiptRequest(a *App, token, method, path, body, origin string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	if token != "" {
		r.AddCookie(&http.Cookie{Name: a.sessions.CookieName(), Value: token})
	}
	w := httptest.NewRecorder()
	a.Handler().ServeHTTP(w, r)
	return w
}

func TestDownloadHistoryConfigValidationAndMerge(t *testing.T) {
	a, token := historyReceiptTestApp(t)
	if rememberDownloadHistory(effectiveConfig(nil)) {
		t.Fatal("history must default off")
	}
	for _, value := range []string{`"true"`, `1`, `null`, `[]`, `{}`} {
		w := receiptRequest(a, token, "POST", "/api/config", `{"download":{"rememberHistory":`+value+`}}`, "")
		if w.Code != 400 {
			t.Fatalf("%s: %d %s", value, w.Code, w.Body.String())
		}
	}
	for _, body := range []string{`{"download":{"rememberHistory":true}}`, `{"download":{"maxSpeed":123}}`} {
		w := receiptRequest(a, token, "POST", "/api/config", body, "")
		if w.Code != 200 {
			t.Fatalf("save: %d %s", w.Code, w.Body.String())
		}
	}
	cfg, err := a.config.Load(context.Background())
	if err != nil || !rememberDownloadHistory(cfg) {
		t.Fatalf("merge lost history: %v %v", cfg, err)
	}
	w := receiptRequest(a, token, "GET", "/api/config", "", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"rememberHistory":true`) {
		t.Fatalf("config read: %d %s", w.Code, w.Body.String())
	}
	// A previously populated monitor cache must not control the live switch.
	for _, enabled := range []bool{false, true, false} {
		cfg["download"].(map[string]any)["rememberHistory"] = enabled
		if err := a.config.Save(context.Background(), cfg); err != nil {
			t.Fatal(err)
		}
		for _, origin := range []string{"history", "live", "url", "stories", "rescue"} {
			item := download.Item{}
			if err := a.prepareDownloadHistory(engine.WithOrigin(context.Background(), origin), &item); err != nil {
				t.Fatal(err)
			}
			if item.RememberHistory != enabled || item.BypassHistory != (origin == "url") {
				t.Fatalf("origin=%s enabled=%v item=%+v", origin, enabled, item)
			}
		}
	}
}

func TestDownloadHistoryAdminBoundariesAndExport(t *testing.T) {
	a, token := historyReceiptTestApp(t)
	guest, err := a.sessions.Create(context.Background(), "guest")
	if err != nil {
		t.Fatal(err)
	}
	routes := []struct{ method, path string }{{"GET", "/api/download-history"}, {"GET", "/api/download-history/export"}, {"POST", "/api/download-history/backfill"}}
	for _, route := range routes {
		for _, session := range []string{"", guest} {
			w := receiptRequest(a, session, route.method, route.path, "", "")
			if w.Code != 401 && w.Code != 403 {
				t.Fatalf("boundary %s %s: %d %s", route.method, route.path, w.Code, w.Body.String())
			}
		}
	}
	if w := receiptRequest(a, token, "POST", "/api/download-history/backfill", "", "https://evil.example"); w.Code != 403 {
		t.Fatalf("CSRF=%d", w.Code)
	}
	if w := receiptRequest(a, token, "GET", "/api/download-history/backfill", "", ""); w.Code != 405 && w.Code != 404 {
		t.Fatalf("method=%d", w.Code)
	}
	cfg, _ := a.config.Load(context.Background())
	cfg["proxy"] = map[string]any{"password": "proxy-secret-never-export"}
	cfg["telegram"] = map[string]any{"apiHash": "telegram-secret-never-export"}
	if err := a.config.Save(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	hash := strings.Repeat("a", 64)
	if _, err := a.db.Writer.Exec(`INSERT INTO downloads(group_id,message_id,file_name,file_path,file_type,status,file_hash,telegram_media_kind,telegram_media_id,telegram_media_size) VALUES('-1',1,'gone.jpg','gone.jpg','photo','completed',?,'photo','123',12),('-1',2,'gone2.jpg','gone2.jpg','photo','completed','','photo','456',20)`, hash); err != nil {
		t.Fatal(err)
	}
	w := receiptRequest(a, token, "POST", "/api/download-history/backfill", `{"path":"/do-not-use","delete":true}`, "")
	if w.Code != 200 {
		t.Fatalf("backfill: %d %s", w.Code, w.Body.String())
	}
	for _, path := range []string{"/api/download-history", "/api/download-history/export"} {
		w = receiptRequest(a, token, "GET", path, "", "")
		if w.Code != 200 {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), "never-export") {
			t.Fatal("configuration secret leaked")
		}
		if strings.HasSuffix(path, "/export") {
			if w.Header().Get("Content-Type") != "application/x-ndjson" || !strings.Contains(w.Header().Get("Content-Disposition"), "attachment;") {
				t.Fatalf("export headers: %v", w.Header())
			}
			lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
			if len(lines) != 2 {
				t.Fatalf("export lines: %s", w.Body.String())
			}
			for _, line := range lines {
				var receipt map[string]any
				if err := json.Unmarshal([]byte(line), &receipt); err != nil {
					t.Fatal(err)
				}
			}
		} else {
			var status map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil {
				t.Fatal(err)
			}
			if status["enabled"] != false || status["entries"] != float64(2) || status["withHash"] != float64(1) || status["withoutHash"] != float64(1) || status["path"] == "/do-not-use" {
				t.Fatalf("status=%v", status)
			}
		}
	}
	// Backfill never fetches missing files.
	if _, err := os.Stat(filepath.Join(a.downloadsDir, "gone.jpg")); !os.IsNotExist(err) {
		t.Fatalf("backfill created media: %v", err)
	}
}

func TestDownloadHistoryFailedBackfillDoesNotEnable(t *testing.T) {
	a, token := historyReceiptTestApp(t)
	s, err := a.library.HistoryStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.Path, []byte("corrupt-secret-never-return\n"), 0600); err != nil {
		t.Fatal(err)
	}
	w := receiptRequest(a, token, "POST", "/api/config", `{"download":{"rememberHistory":true}}`, "")
	if w.Code != 500 || !strings.Contains(w.Body.String(), "backfill failed") || strings.Contains(w.Body.String(), "corrupt-secret") {
		t.Fatalf("failure=%d %s", w.Code, w.Body.String())
	}
	cfg, err := a.config.Load(context.Background())
	if err != nil || rememberDownloadHistory(cfg) {
		t.Fatalf("failed enable persisted: %v %v", cfg, err)
	}
	for _, path := range []string{"/api/download-history", "/api/download-history/export"} {
		w := receiptRequest(a, token, "GET", path, "", "")
		if w.Code != 500 || strings.Contains(w.Body.String(), "corrupt-secret") {
			t.Fatalf("error leak %d %s", w.Code, w.Body.String())
		}
	}
	// Failed startup backfill is retried rather than poisoning a once-only latch.
	ensureMap(cfg, "download")["rememberHistory"] = true
	if err := a.config.Save(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	item := download.Item{}
	if err := a.prepareDownloadHistory(context.Background(), &item); err == nil {
		t.Fatal("enabled startup ignored failed backfill")
	}
	if err := os.WriteFile(s.Path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.prepareDownloadHistory(context.Background(), &item); err != nil {
		t.Fatal(err)
	}
}
