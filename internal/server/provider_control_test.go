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

func adminCall(t *testing.T, method, url string, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin-tok")
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

func TestProviderEnableAndRestoreAPI(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	handler, _, _ := buildTestServer(t, testConfig(), ups)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	status, raw := adminCall(t, http.MethodPut, ts.URL+"/api/providers/mock/enabled", `{"enabled":false}`)
	if status != http.StatusOK {
		t.Fatalf("disable status=%d body=%s", status, raw)
	}
	_, raw = adminCall(t, http.MethodGet, ts.URL+"/api/providers", "")
	var list struct {
		Providers []struct {
			Name        string `json:"name"`
			Enabled     bool   `json:"enabled"`
			Available   bool   `json:"available"`
			Credentials []struct {
				ID    string `json:"id"`
				State string `json:"state"`
			} `json:"credentials"`
		} `json:"providers"`
	}
	if err := json.Unmarshal(raw, &list); err != nil || len(list.Providers) != 1 {
		t.Fatalf("decode providers: %v %s", err, raw)
	}
	if list.Providers[0].Enabled || list.Providers[0].Available {
		t.Fatalf("provider still enabled: %+v", list.Providers[0])
	}
	if len(list.Providers[0].Credentials) != 1 {
		t.Fatalf("credentials = %+v", list.Providers[0].Credentials)
	}
	credID := list.Providers[0].Credentials[0].ID

	status, raw = adminCall(t, http.MethodPut, ts.URL+"/api/providers/mock/credentials/"+credID+"/enabled", `{"enabled":false}`)
	if status != http.StatusOK {
		t.Fatalf("disable credential status=%d body=%s", status, raw)
	}
	status, raw = adminCall(t, http.MethodPost, ts.URL+"/api/providers/mock/restore", `{}`)
	if status != http.StatusOK {
		t.Fatalf("restore status=%d body=%s", status, raw)
	}
	_, raw = adminCall(t, http.MethodGet, ts.URL+"/api/providers", "")
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatal(err)
	}
	if !list.Providers[0].Enabled || !list.Providers[0].Available || list.Providers[0].Credentials[0].State != "active" {
		t.Fatalf("restore did not clear state: %+v", list.Providers[0])
	}
}

func TestModelTestAPI(t *testing.T) {
	var upstreamCalls int
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls++
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		if body["model"] == "fail-1" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":{"message":"bad key"}}`)
			return
		}
		if body["stream"] == true {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"think\"}}]}\n\n")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
			_, _ = io.WriteString(w, "data: {\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"total_tokens\":5},\"choices\":[]}\n\n")
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"x","model":"mock-1","choices":[{"message":{"role":"assistant","content":"hello","reasoning_content":"think"}}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`)
	}))
	defer upstream.Close()

	cfg := testConfig()
	cfg.Providers[0].BaseURL = upstream.URL + "/v1"
	cfg.Providers[0].Models = []string{"mock-1", "fail-1"}
	handler, _, _ := buildTestServer(t, cfg, upstream)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	status, raw := adminCall(t, http.MethodPost, ts.URL+"/api/providers/mock/models/test", `{"model":"mock-1","prompt":"hi","stream":false}`)
	if status != http.StatusOK {
		t.Fatalf("nonstream status=%d body=%s", status, raw)
	}
	var res struct {
		OK        bool   `json:"ok"`
		Content   string `json:"content"`
		Reasoning string `json:"reasoning"`
		Usage     struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatal(err)
	}
	if !res.OK || res.Content != "hello" || res.Reasoning != "think" || res.Usage.TotalTokens != 5 {
		t.Fatalf("nonstream result = %+v raw=%s", res, raw)
	}

	status, raw = adminCall(t, http.MethodPost, ts.URL+"/api/providers/mock/models/test", `{"model":"mock-1","prompt":"hi","stream":true}`)
	if status != http.StatusOK {
		t.Fatalf("stream status=%d body=%s", status, raw)
	}
	res = struct {
		OK        bool   `json:"ok"`
		Content   string `json:"content"`
		Reasoning string `json:"reasoning"`
		Usage     struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}{}
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatal(err)
	}
	if !res.OK || res.Content != "hello" || res.Reasoning != "think" || res.Usage.TotalTokens != 5 {
		t.Fatalf("stream result = %+v raw=%s", res, raw)
	}

	status, raw = adminCall(t, http.MethodPost, ts.URL+"/api/providers/mock/models/test", `{"model":"fail-1","prompt":"hi","stream":false}`)
	if status != http.StatusOK || !strings.Contains(string(raw), `"ok":false`) {
		t.Fatalf("failure result status=%d body=%s", status, raw)
	}
	_, raw = adminCall(t, http.MethodGet, ts.URL+"/api/providers", "")
	if strings.Contains(string(raw), `"state":"disabled"`) {
		t.Fatalf("model test penalized credential: %s", raw)
	}
	if upstreamCalls < 3 {
		t.Fatalf("upstream calls = %d", upstreamCalls)
	}
}
