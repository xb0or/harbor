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

func TestRotateKeyPreservesMetadataAndInvalidatesOldSecret(t *testing.T) {
	s := NewStore()
	k := s.Add("hr-old-secret-123456", []string{"m"})
	expires := time.Now().Add(time.Hour).Truncate(time.Second)
	if updated := s.SetMetadata(k.ID, "生产 Key", expires); updated == nil {
		t.Fatal("set metadata failed")
	}

	newSecret := "hr-new-secret-654321"
	rotated, oldSecret, ok := s.Rotate(k.ID, newSecret)
	if !ok || rotated == nil {
		t.Fatal("rotate failed")
	}
	if oldSecret != "hr-old-secret-123456" {
		t.Fatalf("old secret = %q", oldSecret)
	}
	if rotated.ID != k.ID || rotated.Name != "生产 Key" || !rotated.ExpiresAt.Equal(expires) {
		t.Fatalf("metadata changed: %+v", rotated)
	}
	if rotated.Hash != Hash(newSecret) || rotated.Prefix != Prefix(newSecret) {
		t.Fatalf("hash/prefix not rotated: %+v", rotated)
	}
	if len(rotated.AllowedModels) != 1 || rotated.AllowedModels[0] != "m" {
		t.Fatalf("allowed models changed: %+v", rotated.AllowedModels)
	}
	if _, err := s.Authenticate("hr-old-secret-123456"); err != ErrUnknown {
		t.Fatalf("old secret auth error = %v, want ErrUnknown", err)
	}
	if got, err := s.Authenticate(newSecret); err != nil || got.ID != k.ID {
		t.Fatalf("new secret auth = %+v, %v", got, err)
	}
	if got, ok := s.SecretFor(k.ID); !ok || got != newSecret {
		t.Fatalf("SecretFor = %q, %v", got, ok)
	}
}
