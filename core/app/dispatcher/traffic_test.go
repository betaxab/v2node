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
			d.EnsureNode("a", "test", 0).Traffic.Tx("one", 3)
			d.EnsureNode("a", "test", 0).Traffic.Rx("two", 5)
			d.EnsureNode("b", "test", 0).Traffic.Rx("one", 7)
		})
	}
	close(start)
	wg.Wait()
	a, b := &d.Node("a").Traffic, &d.Node("b").Traffic
	if a == b || a.Len() != 2 || b.Len() != 1 || a.GetUpCount("one") != 384 || a.GetDownCount("two") != 640 || b.GetDownCount("one") != 896 || a.GetDownCount("one") != 0 || b.GetUpCount("one") != 0 {
		t.Fatal("lost or mixed traffic across users or nodes")
	}
}
