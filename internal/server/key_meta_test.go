package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestParseKeyExpiryKeepsOffset(t *testing.T) {
	got, err := parseKeyExpiry("2030-01-01T00:00:00+08:00")
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2029, 12, 31, 16, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("expiry = %s, want %s", got, want)
	}
}

func TestKeyMetadataCopyAndExpiryAPI(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	handler, _, _ := buildTestServer(t, testConfig(), ups)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	future := time.Now().Add(24 * time.Hour).Format(time.RFC3339)
	status, raw := adminCall(t, http.MethodPost, ts.URL+"/api/keys", `{"name":"生产 Key","allowed_models":["mock-1"],"expires_at":"`+future+`"}`)
	if status != http.StatusOK {
		t.Fatalf("create status=%d body=%s", status, raw)
	}
	var created struct {
		ID     string `json:"id"`
		Secret string `json:"secret"`
	}
	if err := json.Unmarshal(raw, &created); err != nil || created.Secret == "" {
		t.Fatalf("create parse: %v %s", err, raw)
	}

	status, raw = adminCall(t, http.MethodGet, ts.URL+"/api/keys", "")
	if status != http.StatusOK || !strings.Contains(string(raw), `"name":"生产 Key"`) || !strings.Contains(string(raw), `"expires_at"`) {
		t.Fatalf("list status=%d body=%s", status, raw)
	}

	status, raw = adminCall(t, http.MethodGet, ts.URL+"/api/keys/"+created.ID+"/secret", "")
	if status != http.StatusOK || !strings.Contains(string(raw), created.Secret) {
		t.Fatalf("secret status=%d body=%s", status, raw)
	}

	status, raw = adminCall(t, http.MethodPut, ts.URL+"/api/keys/"+created.ID, `{"name":"改名 Key","expires_at":"2030-01-01","allowed_models":[]}`)
	if status != http.StatusOK {
		t.Fatalf("update status=%d body=%s", status, raw)
	}
	_, raw = adminCall(t, http.MethodGet, ts.URL+"/api/keys", "")
	if !strings.Contains(string(raw), `"name":"改名 Key"`) || !strings.Contains(string(raw), `"expires_at"`) {
		t.Fatalf("updated list = %s", raw)
	}

	// 过期 Key 不能调用数据面。
	status, raw = adminCall(t, http.MethodPost, ts.URL+"/api/keys", `{"name":"过期","expires_at":"2000-01-01"}`)
	if status != http.StatusOK {
		t.Fatalf("create expired status=%d body=%s", status, raw)
	}
	var expired struct {
		Secret string `json:"secret"`
	}
	if err := json.Unmarshal(raw, &expired); err != nil || expired.Secret == "" {
		t.Fatalf("expired parse: %v %s", err, raw)
	}
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+expired.Secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expired key status=%d want 401", resp.StatusCode)
	}
}
