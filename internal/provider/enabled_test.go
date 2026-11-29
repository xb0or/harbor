package provider

import "testing"

func TestProviderDisableCredentialRestore(t *testing.T) {
	p := New("p", "openai-compatible", "https://example.com/v1", []string{"m"}, []string{"s1", "s2"}, 0, 0, 2, 0, 0, 0, 0)
	if !p.Enabled() || !p.Available() {
		t.Fatal("provider should start enabled and available")
	}
	cred := p.Credentials()[0]
	if _, ok := p.SetCredentialEnabled(cred.ID, false); !ok {
		t.Fatal("disable credential failed")
	}
	if p.Available() != true {
		t.Fatal("second credential should keep provider available")
	}
	p.SetCredentialEnabled(cred.ID, true)
	if c := p.Credentials()[0]; c.Status != CredActive || !c.CooldownUntil.IsZero() {
		t.Fatalf("credential not restored: %+v", c)
	}

	p.SetEnabled(false)
	if p.Enabled() || p.Available() {
		t.Fatal("disabled provider must not be available")
	}
	mgr := NewManager([]*Provider{p}, map[string][]ModelRoute{"m": {{Provider: "p"}}})
	if got := mgr.ModelProviders("m"); len(got) != 0 {
		t.Fatalf("disabled provider routed: %d", len(got))
	}
	if got := mgr.PublicModels(); len(got) != 0 {
		t.Fatalf("disabled provider models exposed: %v", got)
	}
	p.SetEnabled(true)
	if got := mgr.ModelProviders("m"); len(got) != 1 {
		t.Fatalf("re-enabled provider not routed: %d", len(got))
	}
}

func TestRestoreAllCredentials(t *testing.T) {
	p := New("p", "openai-compatible", "https://example.com/v1", []string{"m"}, []string{"s1", "s2"}, 0, 0, 1, 0, 0, 0, 0)
	for _, c := range p.Credentials() {
		p.SetCredentialEnabled(c.ID, false)
	}
	if p.Available() {
		t.Fatal("all credentials disabled but provider available")
	}
	if n := p.RestoreAllCredentials(); n != 2 {
		t.Fatalf("restored = %d", n)
	}
	if !p.Available() {
		t.Fatal("restore did not make provider available")
	}
}
