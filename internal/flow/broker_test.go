package flow

import (
	"testing"
	"time"
)

func TestBrokerBackoffBounds(t *testing.T) {
	for retries, capMS := range map[int]int{0: 250, 1: 250, 2: 500, 3: 1000, 1000: 1000} {
		limit := time.Duration(capMS) * time.Millisecond
		for range 100 {
			if d := brokerBackoff(retries); d < limit*3/4 || d > limit {
				t.Fatalf("attempt %d slept %s, expected %s to %s", retries, d, limit*3/4, limit)
			}
		}
	}
}
