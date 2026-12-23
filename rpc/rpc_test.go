package rpc

import (
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	for range 200 {
		if d := backoff(100, 1000, 1); d < 50 || d > 100 {
			t.Fatalf("attempt 1: %d", d)
		}
		if d := backoff(100, 1000, 60); d < 500 || d > 1000 {
			t.Fatalf("attempt 60: %d", d)
		}
	}
	if d := backoff(1, time.Hour, 1); d < 0 || d > 1 {
		t.Fatalf("tiny backoff: %d", d)
	}
}
