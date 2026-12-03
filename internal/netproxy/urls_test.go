package netproxy

import "testing"

func TestParseProxyURLs(t *testing.T) {
	nodes, err := ParseProxyURLs(`
# comment
socks5://2L8KP9DD:pass123@74.50.16.149:48151
socks5h://user:p%40ss@proxy.example.com:1080#日本节点
http://user:pass@127.0.0.1:7890
https://proxy.example.com:443
bad-line
socks5://2L8KP9DD:pass123@74.50.16.149:48151
`)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 4 {
		t.Fatalf("nodes = %+v", nodes)
	}
	if nodes[0].Type != "socks5" || nodes[0].Host != "74.50.16.149" || nodes[0].Port != 48151 || nodes[0].Username != "2L8KP9DD" || nodes[0].Password != "pass123" {
		t.Fatalf("socks node = %+v", nodes[0])
	}
	if nodes[1].Type != "socks5" || nodes[1].Name != "日本节点" || nodes[1].Password != "p@ss" {
		t.Fatalf("socks5h node = %+v", nodes[1])
	}
	if nodes[2].Type != "http" || nodes[2].Port != 7890 {
		t.Fatalf("http node = %+v", nodes[2])
	}
	if nodes[3].Type != "https" || nodes[3].Port != 443 {
		t.Fatalf("https node = %+v", nodes[3])
	}
}

func TestParseProxyURLsRejectsEmpty(t *testing.T) {
	if _, err := ParseProxyURLs("not a proxy\nhttp://missing-port"); err == nil {
		t.Fatal("expected error")
	}
}
