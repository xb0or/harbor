package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"harbor/internal/provider"
)

// TestProviderModelViewsStates 模型状态只取决于「启用/映射」：
// 无映射启用 = visible，有映射 = mapped，禁用 = disabled；不再有 hidden。
func TestProviderModelViewsStates(t *testing.T) {
	p := provider.New("p", "openai-compatible", "https://api.example.com/v1",
		[]string{"direct", "mapped:dev", "off"}, nil, 0, 0, 0, 0, 0, 0, 0)
	off := false
	p.SetModelSpecs([]provider.ModelSpec{
		{ID: "direct"},
		{ID: "mapped:dev"},
		{ID: "off", Enabled: &off},
	})
	mgr := provider.NewManager([]*provider.Provider{p}, map[string][]provider.ModelRoute{
		"unified": {{Provider: "p", UpstreamModel: "mapped:dev"}},
	})
	srv := &Server{mgr: mgr}
	views, ok := srv.providerModelViews("p")
	if !ok {
		t.Fatal("provider not found")
	}
	got := map[string]string{}
	for _, v := range views {
		got[v.ID] = v.State
	}
	if got["direct"] != "visible" {
		t.Fatalf("direct state = %q, want visible", got["direct"])
	}
	if got["mapped:dev"] != "mapped" {
		t.Fatalf("mapped state = %q, want mapped", got["mapped:dev"])
	}
	if got["off"] != "disabled" {
		t.Fatalf("off state = %q, want disabled", got["off"])
	}
	for id, state := range got {
		if state == "hidden" {
			t.Fatalf("model %s must not be hidden", id)
		}
	}
}

func TestSetRouteRejectsUndeclaredUpstream(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	srv, _, _ := buildTestServerWithServer(t, testConfig(), ups)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	status, raw := adminCall(t, http.MethodPost, ts.URL+"/api/routes", `{"model":"ghost","mappings":[{"provider":"mock","upstream_model":"ghost:dev"}]}`)
	if status != http.StatusBadRequest {
		t.Fatalf("undeclared route status=%d body=%s", status, raw)
	}
	status, raw = adminCall(t, http.MethodPost, ts.URL+"/api/routes", `{"model":"mock-1","mappings":[{"provider":"mock","upstream_model":"mock-1"}]}`)
	if status != http.StatusOK {
		t.Fatalf("declared route status=%d body=%s", status, raw)
	}
}

func TestAvailableModelsAPI(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	srv, _, _ := buildTestServerWithServer(t, testConfig(), ups)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	status, raw := adminCall(t, http.MethodGet, ts.URL+"/api/models/available", "")
	if status != http.StatusOK {
		t.Fatalf("available models status=%d body=%s", status, raw)
	}
	if !strings.Contains(string(raw), `"mock-1"`) {
		t.Fatalf("available models = %s", raw)
	}
}

// TestReadModelProbeBodyAllowsMultiMiBCatalog 回归 1 MiB 上限误伤：
// infron.ai 等上游的完整模型目录会超过 1 MiB，但远小于新上限。
func TestReadModelProbeBodyAllowsMultiMiBCatalog(t *testing.T) {
	payload := bytes.Repeat([]byte("a"), 2<<20)
	got, err := readModelProbeBody(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("2 MiB catalog should be accepted: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("catalog body changed while reading")
	}
}

func TestReadModelProbeBodyRejectsOversize(t *testing.T) {
	_, err := readModelProbeBodyLimit(strings.NewReader("123456789"), 8)
	if err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("oversize body error = %v", err)
	}
}
