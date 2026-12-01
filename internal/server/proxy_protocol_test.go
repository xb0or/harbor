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

func TestProxyImportedProtocolPreserved(t *testing.T) {
	up := newMockUpstream(10 * time.Millisecond)
	ups := httptest.NewServer(up.Handler())
	defer ups.Close()
	srv, _, _ := buildTestServerWithServer(t, testConfig(), ups)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	put := func(body string) []byte {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/proxy", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer admin-tok")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT proxy status=%d body=%s", resp.StatusCode, raw)
		}
		return raw
	}

	put(`{"mode":"direct","active":"ss1","nodes":[{"id":"ss1","name":"SS","type":"ss","host":"127.0.0.1","port":8388,"raw":{"type":"ss","server":"127.0.0.1","port":8388,"cipher":"aes-256-gcm","password":"p"}}],"clash_url":""}`)

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/proxy", nil)
	req.Header.Set("Authorization", "Bearer admin-tok")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var view proxySettings
	if err := json.Unmarshal(raw, &view); err != nil {
		t.Fatal(err)
	}
	if len(view.Nodes) != 1 || view.Nodes[0].Raw != nil {
		t.Fatalf("view must not expose raw options: %s", raw)
	}

	// 列表保存时不会回传 raw；服务端应按 ID 保留已导入的协议参数。
	put(`{"mode":"direct","active":"ss1","nodes":[{"id":"ss1","name":"SS","type":"ss","host":"127.0.0.1","port":8388}],"clash_url":""}`)
	srv.proxyMu.RLock()
	got := srv.proxyCfg.Nodes[0]
	srv.proxyMu.RUnlock()
	if got.Raw["cipher"] != "aes-256-gcm" || got.Raw["password"] != "p" {
		t.Fatalf("raw options lost: %+v", got.Raw)
	}
}
