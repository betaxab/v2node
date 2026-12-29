package dispatcher

import (
	"sync"
	"testing"
)

func TestConcurrentNodeCounter(t *testing.T) {
	var d DefaultDispatcher
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 128 {
		wg.Go(func() {
			<-start
			d.trafficCounter("a").Tx("one", 3)
			d.trafficCounter("a").Rx("two", 5)
			d.trafficCounter("b").Rx("one", 7)
		})
	}
	close(start)
	wg.Wait()
	a, b := d.trafficCounter("a"), d.trafficCounter("b")
	if a == b || a.Len() != 2 || b.Len() != 1 || a.GetUpCount("one") != 384 || a.GetDownCount("two") != 640 || b.GetDownCount("one") != 896 || a.GetDownCount("one") != 0 || b.GetUpCount("one") != 0 {
		t.Fatal("lost or mixed traffic across users or nodes")
	}
}
