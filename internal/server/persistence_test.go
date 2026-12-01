package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"harbor/internal/db"
)

func TestProxyConfigPersistsToStore(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	store, err := db.Open(filepath.Join(t.TempDir(), "harbor.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	srv, _, _ := buildTestServerWithServer(t, testConfig(), ups)
	srv.store = store
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	status, raw := adminCall(t, http.MethodPut, ts.URL+"/api/proxy", `{"mode":"direct","active":"","nodes":[{"id":"node-1","name":"持久节点","type":"http","host":"127.0.0.1","port":7890}],"clash_url":""}`)
	if status != http.StatusOK {
		t.Fatalf("put proxy status=%d body=%s", status, raw)
	}
	saved, err := store.GetSetting(settingProxy)
	if err != nil {
		t.Fatal(err)
	}
	var cfg proxySettings
	if err := json.Unmarshal([]byte(saved), &cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Nodes) != 1 || cfg.Nodes[0].ID != "node-1" {
		t.Fatalf("saved proxy config = %s", saved)
	}
}

func TestLogsReadPersisted(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	store, err := db.Open(filepath.Join(t.TempDir(), "harbor.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.AppendLog(db.LogEntry{
		Time: time.Now(), Level: "warn", Message: "persisted-log",
		Attrs: map[string]string{"k": "v"},
	}); err != nil {
		t.Fatal(err)
	}

	srv, _, _ := buildTestServerWithServer(t, testConfig(), ups)
	srv.store = store
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	status, raw := adminCall(t, http.MethodGet, ts.URL+"/api/logs?level=warn&limit=10", "")
	if status != http.StatusOK {
		t.Fatalf("logs status=%d body=%s", status, raw)
	}
	var out struct {
		Logs []db.LogEntry `json:"logs"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Logs) != 1 || out.Logs[0].Message != "persisted-log" || out.Logs[0].Attrs["k"] != "v" {
		t.Fatalf("logs = %+v body=%s", out.Logs, raw)
	}
}

func TestStatsReadsPersistedRequests(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	store, err := db.Open(filepath.Join(t.TempDir(), "harbor.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	now := time.Now()
	if err := store.RecordRequest(&db.Request{
		RequestID: "persisted-1", KeyID: "k", Model: "m", Status: "success",
		QueuedAt: now, FinishedAt: now, QueueWaitMs: 12, TokensIn: 7, TokensOut: 3,
	}); err != nil {
		t.Fatal(err)
	}

	srv, _, _ := buildTestServerWithServer(t, testConfig(), ups)
	srv.store = store
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	status, raw := adminCall(t, http.MethodGet, ts.URL+"/api/stats", "")
	if status != http.StatusOK {
		t.Fatalf("stats status=%d body=%s", status, raw)
	}
	var out struct {
		Today struct {
			Requests int64 `json:"requests"`
			Success  int64 `json:"success"`
			Tokens   int64 `json:"tokens_total"`
		} `json:"today"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if out.Today.Requests != 1 || out.Today.Success != 1 || out.Today.Tokens != 10 {
		t.Fatalf("today = %+v body=%s", out.Today, raw)
	}
}
