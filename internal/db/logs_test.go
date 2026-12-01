package db

import (
	"testing"
	"time"
)

func TestLogsPersistAndFilter(t *testing.T) {
	d, _ := openTest(t)
	now := time.Now()
	for i, level := range []string{"info", "warn", "error"} {
		if err := d.AppendLog(LogEntry{
			Time:  now.Add(time.Duration(i) * time.Millisecond),
			Level: level, Message: "msg-" + level,
			Attrs: map[string]string{"i": level},
		}); err != nil {
			t.Fatal(err)
		}
	}
	all, err := d.ListLogs("", time.Time{}, 10)
	if err != nil || len(all) != 3 {
		t.Fatalf("logs=%v err=%v", all, err)
	}
	warns, err := d.ListLogs("warn", time.Time{}, 10)
	if err != nil || len(warns) != 1 || warns[0].Message != "msg-warn" || warns[0].Attrs["i"] != "warn" {
		t.Fatalf("warns=%v err=%v", warns, err)
	}
	since, err := d.ListLogs("", now.Add(time.Millisecond), 10)
	if err != nil || len(since) != 2 {
		t.Fatalf("since=%v err=%v", since, err)
	}
}
