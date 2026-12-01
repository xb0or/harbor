package key

import (
	"testing"
	"time"
)

func TestKeyMetadataSecretAndExpiry(t *testing.T) {
	s := NewStore()
	k := s.Add("hr-test-secret-123456", []string{"m"})
	if k.Secret == "" {
		t.Fatal("runtime secret not retained")
	}
	if got, ok := s.SecretFor(k.ID); !ok || got != "hr-test-secret-123456" {
		t.Fatalf("secret = %q ok=%v", got, ok)
	}
	future := time.Now().Add(time.Hour)
	updated := s.SetMetadata(k.ID, "生产 Key", future)
	if updated == nil || updated.Name != "生产 Key" || !updated.ExpiresAt.Equal(future) {
		t.Fatalf("metadata not updated: %+v", updated)
	}
	if updated.EffectiveStatus() != StatusActive {
		t.Fatalf("future key status = %s", updated.EffectiveStatus())
	}
	past := time.Now().Add(-time.Hour)
	expired := s.SetMetadata(k.ID, "过期 Key", past)
	if expired.EffectiveStatus() != StatusExpired {
		t.Fatalf("expired key status = %s", expired.EffectiveStatus())
	}
	if _, err := s.Authenticate("hr-test-secret-123456"); err != ErrExpired {
		t.Fatalf("authenticate expired = %v", err)
	}
}

func TestRestoreMetadataName(t *testing.T) {
	s := NewStore()
	k := s.Add("hr-restore-secret", nil)
	if !s.RestoreMetadata(k.Hash, k.ID, k.Prefix, "恢复名称", StatusActive, []string{"m"}, k.CreatedAt, time.Time{}) {
		t.Fatal("restore metadata failed")
	}
	got, ok := s.Get(k.ID)
	if !ok || got.Name != "恢复名称" {
		t.Fatalf("name = %+v", got)
	}
}
