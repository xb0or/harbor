package provider

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
)

func TestUpstreamClientForProxy(t *testing.T) {
	SetProxyDialer(nil)
	sentinel := errors.New("fake proxy dial")
	dial := func(context.Context, string, string) (net.Conn, error) { return nil, sentinel }
	SetProxyLookup(func(id string) (func(context.Context, string, string) (net.Conn, error), bool) {
		if id == "node-1" {
			return dial, true
		}
		return nil, false
	})
	defer SetProxyLookup(nil)
	defer SetProxyDialer(nil)

	if c := upstreamClientFor(false, "direct"); c != upstreamHTTPClient {
		t.Fatal("direct client should bypass proxy")
	}
	c := upstreamClientFor(false, "node-1")
	tr, ok := c.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport = %T", c.Transport)
	}
	if _, err := tr.DialContext(context.Background(), "tcp", "example.com:443"); !errors.Is(err, sentinel) {
		t.Fatalf("proxy dial err = %v", err)
	}
	if c := upstreamClientFor(false, "missing"); c == nil {
		t.Fatal("missing proxy should fall back to global client")
	}
}

func TestProviderProxyFields(t *testing.T) {
	p := New("p", "openai-compatible", "https://api.example.com/v1", []string{"m"}, []string{"s"}, 0, 0, 1, 0, 0, 0, 0)
	p.SetProxyID("node-1")
	c := p.AddCredentialWithProxy("s2", "direct")
	if got := p.Snapshot().ProxyID; got != "node-1" {
		t.Fatalf("provider proxy = %q", got)
	}
	if c.ProxyID != "direct" {
		t.Fatalf("credential proxy = %q", c.ProxyID)
	}
	updated, ok := p.SetCredentialProxy(c.ID, "node-2")
	if !ok || updated.ProxyID != "node-2" {
		t.Fatalf("set credential proxy = %+v ok=%v", updated, ok)
	}
}
