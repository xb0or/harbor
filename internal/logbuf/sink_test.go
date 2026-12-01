package logbuf

import (
	"log/slog"
	"testing"
)

func TestSetSinkFlushesAndReceives(t *testing.T) {
	b := New(10)
	h := NewHandlerWithBuffer(slog.NewTextHandler(discardWriter{}, nil), b)
	log := slog.New(h)
	log.Info("before sink", "k", "v")

	var got []Entry
	b.SetSink(func(e Entry) { got = append(got, e) })
	if len(got) != 1 || got[0].Message != "before sink" || got[0].Attrs["k"] != "v" {
		t.Fatalf("flush = %+v", got)
	}
	log.Warn("after sink")
	if len(got) != 2 || got[1].Level != "warn" || got[1].Message != "after sink" {
		t.Fatalf("sink = %+v", got)
	}
	b.SetSink(nil)
	log.Error("after nil")
	if len(got) != 2 {
		t.Fatalf("nil sink still received: %+v", got)
	}
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }
