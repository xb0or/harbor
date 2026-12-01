package netproxy

import "testing"

func TestParseClashHTTPAndSOCKS5(t *testing.T) {
	raw := []byte(`
proxies:
  - name: HK HTTP
    type: http
    server: 127.0.0.1
    port: 7890
    username: u
    password: p
  - name: JP SOCKS
    type: socks5
    server: proxy.example.com
    port: 1080
  - name: ss node
    type: ss
    server: 1.2.3.4
    port: 8388
    cipher: aes-256-gcm
    password: ss-pass
  - name: vmess node
    type: vmess
    server: 5.6.7.8
    port: 443
    uuid: 11111111-1111-1111-1111-111111111111
    alterId: 0
    cipher: auto
    tls: true
  - name: trojan node
    type: trojan
    server: 9.9.9.9
    port: 443
    password: tp
`)
	nodes, err := ParseClash(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 5 {
		t.Fatalf("nodes = %+v", nodes)
	}
	if nodes[0].Type != "http" || nodes[0].Name != "HK HTTP" || nodes[0].Port != 7890 {
		t.Fatalf("http node = %+v", nodes[0])
	}
	if nodes[1].Type != "socks5" || nodes[1].Host != "proxy.example.com" {
		t.Fatalf("socks node = %+v", nodes[1])
	}
	if nodes[2].Type != "ss" || nodes[2].Raw["cipher"] != "aes-256-gcm" {
		t.Fatalf("ss node = %+v", nodes[2])
	}
	if nodes[3].Type != "vmess" || nodes[3].Raw["uuid"] == "" {
		t.Fatalf("vmess node = %+v", nodes[3])
	}
	if nodes[4].Type != "trojan" || nodes[4].Raw["password"] != "tp" {
		t.Fatalf("trojan node = %+v", nodes[4])
	}
	if nodes[0].ID == "" || nodes[0].ID == nodes[1].ID {
		t.Fatalf("ids = %q %q", nodes[0].ID, nodes[1].ID)
	}
}

func TestMihomoDialerBuildsSS(t *testing.T) {
	dial, closeFn, err := DialerWithClose(Node{
		Type: "ss", Host: "127.0.0.1", Port: 8388,
		Raw: map[string]any{"type": "ss", "server": "127.0.0.1", "port": 8388, "cipher": "aes-256-gcm", "password": "p"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if dial == nil || closeFn == nil {
		t.Fatal("dialer/closer missing")
	}
	closeFn()
}

func TestDialerRejectsUnsupported(t *testing.T) {
	if _, err := Dialer(Node{Type: "made-up", Host: "x", Port: 1}); err == nil {
		t.Fatal("expected unsupported proxy type error")
	}
}
