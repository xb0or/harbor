package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAutoQueueCapacity(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	cfg := testConfig()
	auto := true
	cfg.Queue.AutoCapacity = &auto
	cfg.Queue.PerConcurrency = 2
	handler, sched, _ := buildTestServer(t, cfg, ups)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	if got := sched.Stats().MaxDepth; got != 4 {
		t.Fatalf("auto depth = %d, want 4 (provider concurrency 2 x 2)", got)
	}

	status, raw := adminCall(t, http.MethodPut, ts.URL+"/api/settings", `{"auto_queue_capacity":false}`)
	if status != http.StatusOK {
		t.Fatalf("disable auto status=%d body=%s", status, raw)
	}
	if got := sched.Stats().MaxDepth; got != 200 {
		t.Fatalf("manual depth = %d, want 200", got)
	}

	status, raw = adminCall(t, http.MethodPut, ts.URL+"/api/settings", `{"auto_queue_capacity":true,"queue_per_concurrency":3}`)
	if status != http.StatusOK {
		t.Fatalf("enable auto status=%d body=%s", status, raw)
	}
	if got := sched.Stats().MaxDepth; got != 6 {
		t.Fatalf("auto depth = %d, want 6", got)
	}

	status, raw = adminCall(t, http.MethodPost, ts.URL+"/api/providers", `{"name":"extra","type":"openai-compatible","base_url":"https://extra.example/v1","models":["m"],"credentials":["s"],"concurrency":3}`)
	if status != http.StatusOK {
		t.Fatalf("create provider status=%d body=%s", status, raw)
	}
	if got := sched.Stats().MaxDepth; got != 15 {
		t.Fatalf("depth after provider = %d, want 15", got)
	}
}
