package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"harbor/internal/db"
	"harbor/internal/key"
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

func keyDataPlaneStatus(t *testing.T, baseURL, secret string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, baseURL+"/v1/models", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func TestKeyRotateAPIAndPersistence(t *testing.T) {
	dir := t.TempDir()
	store, err := db.Open(filepath.Join(dir, "harbor.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()
	if err := store.Migrate(); err != nil {
		t.Fatalf("db.Migrate: %v", err)
	}
	cfg := testConfig()
	cfg.Storage.KeyPath = filepath.Join(dir, "harbor.key")
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	handler, _ := buildTestServerWithStore(t, cfg, ups, store)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	future := time.Now().Add(24 * time.Hour).Format(time.RFC3339)
	status, raw := adminCall(t, http.MethodPost, ts.URL+"/api/keys", `{"name":"轮换 Key","allowed_models":["mock-1"],"expires_at":"`+future+`"}`)
	if status != http.StatusOK {
		t.Fatalf("create status=%d body=%s", status, raw)
	}
	var created struct {
		ID     string `json:"id"`
		Secret string `json:"secret"`
	}
	if err := json.Unmarshal(raw, &created); err != nil || created.ID == "" || created.Secret == "" {
		t.Fatalf("create parse: %v %s", err, raw)
	}

	status, raw = adminCall(t, http.MethodPost, ts.URL+"/api/keys/"+created.ID+"/rotate", `{}`)
	if status != http.StatusOK {
		t.Fatalf("rotate status=%d body=%s", status, raw)
	}
	var rotated struct {
		ID        string `json:"id"`
		Prefix    string `json:"prefix"`
		Secret    string `json:"secret"`
		Name      string `json:"name"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.Unmarshal(raw, &rotated); err != nil {
		t.Fatalf("rotate parse: %v %s", err, raw)
	}
	if rotated.ID != created.ID || rotated.Secret == "" || rotated.Secret == created.Secret {
		t.Fatalf("rotate response = %+v", rotated)
	}
	if rotated.Name != "轮换 Key" || rotated.ExpiresAt == "" || rotated.Prefix != key.Prefix(rotated.Secret) {
		t.Fatalf("rotate metadata = %+v", rotated)
	}
	if got := keyDataPlaneStatus(t, ts.URL, created.Secret); got != http.StatusUnauthorized {
		t.Fatalf("old secret status=%d want 401", got)
	}
	if got := keyDataPlaneStatus(t, ts.URL, rotated.Secret); got != http.StatusOK {
		t.Fatalf("new secret status=%d want 200", got)
	}

	rows, err := store.ListKeys()
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	var persisted *db.Key
	for _, row := range rows {
		if row.ID == created.ID {
			persisted = row
			break
		}
	}
	if persisted == nil {
		t.Fatalf("rotated key %s not persisted", created.ID)
	}
	if persisted.KeyHash != key.Hash(rotated.Secret) || persisted.Prefix != key.Prefix(rotated.Secret) || persisted.Name != "轮换 Key" {
		t.Fatalf("persisted row = %+v", persisted)
	}
	encKey, err := db.LoadOrCreateKey(cfg.Storage.KeyPath)
	if err != nil {
		t.Fatalf("LoadOrCreateKey: %v", err)
	}
	plain, err := db.Decrypt(encKey, persisted.SecretEncrypted)
	if err != nil || plain != rotated.Secret {
		t.Fatalf("persisted secret = %q, %v", plain, err)
	}
	if len(persisted.AllowedModels) != 1 || persisted.AllowedModels[0] != "mock-1" {
		t.Fatalf("persisted allowed models = %+v", persisted.AllowedModels)
	}
}
