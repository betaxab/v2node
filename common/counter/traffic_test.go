package counter

import (
	"sync"
	"testing"
)

func TestResetClearsIntervalAndCarry(t *testing.T) {
	c := NewTrafficCounter()
	drain := func() {
		c.Drain(func(string) int { return 1 }, 1000, func(int, int64, int64) {
			t.Fatal("unexpected billing below threshold")
		})
	}
	c.Tx("one", 900)
	drain()
	c.Reset("one")
	if got := c.IntervalBytes("one"); got != 0 {
		t.Fatalf("interval after reset = %d", got)
	}
	c.Rx("one", 200)
	drain()
	if got := c.IntervalBytes("one"); got != 200 {
		t.Fatalf("first interval after reset = %d, want 200", got)
	}
}

func TestIntervalBytesWithConcurrentWrites(t *testing.T) {
	c := NewTrafficCounter()
	s := c.GetCounter("one")
	var intervals, billed int64
	drain := func(threshold int64) {
		c.Drain(func(string) int { return 1 }, threshold, func(_ int, up, down int64) {
			billed += up + down
		})
		n := c.IntervalBytes("one")
		if n < 0 {
			t.Fatalf("negative interval = %d", n)
		}
		intervals += n
	}
	var writers sync.WaitGroup
	for range 4 {
		writers.Go(func() {
			for range 10000 {
				s.UpCounter.Add(3)
				s.DownCounter.Add(17)
			}
		})
	}
	for range 1000 {
		drain(3000)
	}
	writers.Wait()
	drain(0)
	const want = 4 * 10000 * (3 + 17)
	if intervals != want || billed != want {
		t.Fatalf("intervals=%d billed=%d, want %d each", intervals, billed, want)
	}
}
