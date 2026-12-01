package db

import (
	"testing"
	"time"
)

func TestTodayStatsAggregate(t *testing.T) {
	d, _ := openTest(t)
	now := time.Now()
	for i, row := range []Request{
		{RequestID: "r1", KeyID: "k", Model: "m", Status: "success", QueuedAt: now, FinishedAt: now, QueueWaitMs: 10, TokensIn: 100, TokensOut: 50, CachedTokens: 5},
		{RequestID: "r2", KeyID: "k", Model: "m", Status: "error", QueuedAt: now, FinishedAt: now, QueueWaitMs: 20, TokensIn: 30, TokensOut: 10},
	} {
		row.FinishedAt = now.Add(time.Duration(i) * time.Millisecond)
		if err := d.RecordRequest(&row); err != nil {
			t.Fatal(err)
		}
	}
	a, err := d.TodayStats(now)
	if err != nil {
		t.Fatal(err)
	}
	if a.Requests != 2 || a.Success != 1 || a.Failed != 1 || a.Queued != 2 {
		t.Fatalf("aggregate = %+v", a)
	}
	if a.TokensIn != 130 || a.TokensOut != 60 || a.TokensCached != 5 {
		t.Fatalf("tokens = %+v", a)
	}
	if a.P50WaitMs != 20 || a.P95WaitMs != 20 || a.MaxWaitMs != 20 {
		t.Fatalf("waits = %+v", a)
	}
}
