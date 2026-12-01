package db

import (
	"testing"
	"time"
)

func TestKeyNameRoundTrip(t *testing.T) {
	d, _ := openTest(t)
	expires := time.Now().Add(24 * time.Hour).Truncate(time.Second)
	if err := d.UpsertKey(&Key{
		ID: "k1", Name: "生产 Key", Prefix: "hr-test", KeyHash: "hash",
		Status: "active", AllowedModels: []string{"m"}, CreatedAt: time.Now(), ExpiresAt: expires,
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := d.ListKeys()
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	if rows[0].Name != "生产 Key" || !rows[0].ExpiresAt.Equal(expires) {
		t.Fatalf("key metadata = %+v", rows[0])
	}
}
