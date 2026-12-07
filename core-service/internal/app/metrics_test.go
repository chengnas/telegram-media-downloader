package app

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/engine"
	"github.com/gotd/td/tg"
)

func TestMetricsReportQueueFromEngine(t *testing.T) {
	a, srv := socketTestApp(t)
	work := engine.NewWorkStore(a.db.Writer, a.db.Reader)
	for id := 1; id <= 2; id++ {
		message := &tg.Message{ID: id, Date: 1, PeerID: &tg.PeerChannel{ChannelID: 42}, Media: &tg.MessageMediaDocument{Document: &tg.Document{ID: int64(id), Size: 4, DCID: 2}}}
		if _, _, err := work.Enqueue(context.Background(), "one", engine.Target{ID: "-100042", Name: "G"}, message); err != nil {
			t.Fatal(err)
		}
	}
	res, err := srv.Client().Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	body := string(data)
	for _, line := range []string{"tgdl_queue_size 2\n", "tgdl_accounts_loaded 0\n", "tgdl_workers 0\n", "tgdl_active_downloads 0\n", "# TYPE tgdl_workers gauge\n"} {
		if !strings.Contains(body, line) {
			t.Fatalf("metrics lack %q:\n%s", line, body)
		}
	}
}

func metricsBody(t *testing.T, srvURL string) string {
	t.Helper()
	res, err := http.Get(srvURL)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	return string(data)
}

func TestMetricsIncludeDiskDatabaseRotationAndBackupSeries(t *testing.T) {
	a, srv := socketTestApp(t)
	rescueInsert(t, a, 1, "x.bin", nil, nil, 0)
	now := time.Now().UnixMilli()
	res, err := a.db.Writer.Exec(`INSERT INTO backup_destinations(name,provider,config_blob,created_at) VALUES('d','local',X'',?)`, now)
	if err != nil {
		t.Fatal(err)
	}
	dest, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Writer.Exec(`INSERT INTO backup_jobs(destination_id,status,finished_at) VALUES(?,'failed',?)`, dest, now); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Writer.Exec(`INSERT INTO backup_jobs(destination_id,status,finished_at) VALUES(?,'failed',?)`, dest, now-25*60*60*1000); err != nil {
		t.Fatal(err)
	}
	a.diskRotationDeleted.Add(3)
	body := metricsBody(t, srv.URL+"/metrics")
	for _, line := range []string{
		"tgdl_library_bytes 4\n",
		"tgdl_database_bytes ",
		"tgdl_database_wal_bytes ",
		"tgdl_disk_rotation_deleted_total 3\n",
		"tgdl_backup_failed_jobs_24h 1\n",
	} {
		if !strings.Contains(body, line) {
			t.Fatalf("metrics lack %q:\n%s", line, body)
		}
	}
	if !strings.Contains(body, "tgdl_downloads_free_bytes ") {
		t.Fatalf("metrics lack tgdl_downloads_free_bytes:\n%s", body)
	}
	// The monitor exists in this test app, so the FloodWait gauge reports
	// its live count: 0 with no accounts gated. (It is only omitted when
	// the monitor itself is absent.)
	if !strings.Contains(body, "tgdl_floodwait_gated_accounts 0\n") {
		t.Fatalf("metrics lack tgdl_floodwait_gated_accounts 0:\n%s", body)
	}
}

func TestMetricsTokenAuth(t *testing.T) {
	t.Setenv("TGDL_METRICS_TOKEN", "secret")
	_, srv := socketTestApp(t)
	for _, tc := range []struct {
		url  string
		want int
	}{
		{srv.URL + "/metrics", http.StatusUnauthorized},
		{srv.URL + "/metrics?token=wrong", http.StatusUnauthorized},
		{srv.URL + "/metrics?token=secret", http.StatusOK},
	} {
		res, err := srv.Client().Get(tc.url)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.want {
			t.Fatalf("GET %s = %d, want %d", tc.url, res.StatusCode, tc.want)
		}
	}
}

func TestMetricsLoopbackOnlyWithoutToken(t *testing.T) {
	t.Setenv("TGDL_METRICS_TOKEN", "")
	a, _ := socketTestApp(t)
	for _, tc := range []struct {
		remote string
		xff    string
		want   int
	}{
		{"127.0.0.1:1234", "", http.StatusOK},
		{"[::1]:1234", "", http.StatusOK},
		{"192.0.2.1:1234", "", http.StatusUnauthorized},
		{"127.0.0.1:1234", "203.0.113.1", http.StatusUnauthorized},
	} {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.RemoteAddr = tc.remote
		if tc.xff != "" {
			req.Header.Set("X-Forwarded-For", tc.xff)
		}
		rr := httptest.NewRecorder()
		a.Handler().ServeHTTP(rr, req)
		if rr.Code != tc.want {
			t.Fatalf("remote=%q xff=%q metrics = %d, want %d", tc.remote, tc.xff, rr.Code, tc.want)
		}
	}
}
