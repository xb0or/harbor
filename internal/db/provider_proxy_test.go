package db

import (
	"testing"
	"time"
)

func TestProviderAndCredentialProxyRoundTrip(t *testing.T) {
	d, _ := openTest(t)
	if err := d.UpsertProvider(&ProviderRow{
		ID: "p", Name: "p", Type: "openai-compatible", BaseURL: "https://api.example.com/v1",
		Models: []string{"m"}, ProxyID: "node-1", CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := d.ListProviders()
	if err != nil || len(rows) != 1 || rows[0].ProxyID != "node-1" {
		t.Fatalf("provider proxy = %+v err=%v", rows, err)
	}
	if err := d.UpsertCredential(&Credential{
		ID: "c1", ProviderID: "p", SecretEncrypted: "enc", SecretFingerprint: "fp",
		Status: "active", ProxyID: "direct",
	}); err != nil {
		t.Fatal(err)
	}
	creds, err := d.ListCredentials()
	if err != nil || len(creds) != 1 || creds[0].ProxyID != "direct" {
		t.Fatalf("credential proxy = %+v err=%v", creds, err)
	}
}
