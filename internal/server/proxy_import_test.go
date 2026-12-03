package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestProxyImportURLsAPI(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	srv, _, _ := buildTestServerWithServer(t, testConfig(), ups)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	body := `{"text":"socks5://user:pass@127.0.0.1:1080\nhttp://u:p@127.0.0.1:7890"}`
	status, raw := adminCall(t, http.MethodPost, ts.URL+"/api/proxy/import-urls", body)
	if status != http.StatusOK {
		t.Fatalf("import status=%d body=%s", status, raw)
	}
	var out struct {
		Nodes []struct {
			Type     string `json:"type"`
			Host     string `json:"host"`
			Port     int    `json:"port"`
			Username string `json:"username"`
			Password string `json:"password"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Nodes) != 2 || out.Nodes[0].Type != "socks5" || out.Nodes[0].Port != 1080 || out.Nodes[0].Password != "pass" {
		t.Fatalf("nodes = %+v body=%s", out.Nodes, raw)
	}
}
