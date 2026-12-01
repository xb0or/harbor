package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestProviderAndCredentialProxyAPI(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	srv, _, _ := buildTestServerWithServer(t, testConfig(), ups)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	status, raw := adminCall(t, http.MethodPut, ts.URL+"/api/proxy", `{"mode":"direct","active":"","nodes":[{"id":"node-1","name":"代理一","type":"http","host":"127.0.0.1","port":7890}],"clash_url":""}`)
	if status != http.StatusOK {
		t.Fatalf("put proxy status=%d body=%s", status, raw)
	}
	status, raw = adminCall(t, http.MethodPut, ts.URL+"/api/providers/mock", `{"proxy_id":"node-1"}`)
	if status != http.StatusOK {
		t.Fatalf("provider proxy status=%d body=%s", status, raw)
	}

	status, raw = adminCall(t, http.MethodPost, ts.URL+"/api/providers/mock/credentials", `{"secret":"cred-proxy-test","proxy_id":"direct"}`)
	if status != http.StatusOK {
		t.Fatalf("add credential status=%d body=%s", status, raw)
	}
	var added struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &added); err != nil || added.ID == "" {
		t.Fatalf("add credential parse: %v %s", err, raw)
	}

	status, raw = adminCall(t, http.MethodPut, ts.URL+"/api/providers/mock/credentials/"+added.ID+"/proxy", `{"proxy_id":"node-1"}`)
	if status != http.StatusOK {
		t.Fatalf("credential proxy status=%d body=%s", status, raw)
	}

	status, raw = adminCall(t, http.MethodGet, ts.URL+"/api/providers", "")
	if status != http.StatusOK {
		t.Fatalf("list status=%d body=%s", status, raw)
	}
	var list struct {
		Providers []struct {
			Name        string `json:"name"`
			ProxyID     string `json:"proxy_id"`
			Credentials []struct {
				ID      string `json:"id"`
				ProxyID string `json:"proxy_id"`
			} `json:"credentials"`
		} `json:"providers"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, p := range list.Providers {
		if p.Name != "mock" {
			continue
		}
		if p.ProxyID != "node-1" {
			t.Fatalf("provider proxy = %q", p.ProxyID)
		}
		for _, c := range p.Credentials {
			if c.ID == added.ID {
				found = c.ProxyID == "node-1"
			}
		}
	}
	if !found {
		t.Fatalf("credential proxy not found: %s", raw)
	}
}
