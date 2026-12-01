package server

import (
	"net/http/httptest"
	"testing"
	"time"
)

func TestSettingFieldKeys(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	srv, _, _ := buildTestServerWithServer(t, testConfig(), ups)
	want := map[string]bool{
		"queue_max_wait_ms":     true,
		"queue_max_depth":       true,
		"auto_queue_capacity":   true,
		"queue_per_concurrency": true,
		"expose_queue_position": true,
		"request_timeout_ms":    true,
		"max_provider_attempts": true,
		"provider_cooldown_ms":  true,
		"keepalive_enabled":     true,
		"keepalive_interval_ms": true,
		"keepalive_comment":     true,
	}
	got := map[string]bool{}
	for _, f := range srv.buildSettingFields() {
		got[f.Key] = true
	}
	for key := range want {
		if !got[key] {
			t.Fatalf("settings field %q missing; got %v", key, got)
		}
	}
}
