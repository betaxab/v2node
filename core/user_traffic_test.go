package core

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/counter"
	"github.com/wyx2685/v2node/core/app/dispatcher"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/features/inbound"
	"github.com/xtls/xray-core/proxy"
)

type testManager struct{ inbound.Manager }
type testHandler struct{ inbound.Handler }
type testUsers struct {
	proxy.Inbound
	proxy.UserManager
}

func (testManager) GetHandler(context.Context, string) (inbound.Handler, error) {
	return testHandler{}, nil
}
func (testHandler) GetInbound() proxy.Inbound                         { return testUsers{} }
func (testUsers) AddUser(context.Context, *protocol.MemoryUser) error { return nil }
func (testUsers) RemoveUser(context.Context, string) error            { return nil }

func trafficCore(t *testing.T) (*V2Core, *counter.TrafficCounter) {
	t.Helper()
	v := New(nil)
	v.ihm = testManager{}
	v.dispatcher = &dispatcher.DefaultDispatcher{}
	c := counter.NewTrafficCounter()
	v.dispatcher.Counter.Store("node", c)
	addTrafficUser(t, v, 7)
	return v, c
}

func addTrafficUser(t *testing.T, v *V2Core, id int) {
	t.Helper()
	_, err := v.AddUsers(&AddUsersParams{Tag: "node", Users: []panel.UserInfo{{Id: id, Uuid: "one"}}, NodeInfo: &panel.NodeInfo{Type: "hysteria2"}})
	if err != nil {
		t.Fatal(err)
	}
}

func expectTraffic(t *testing.T, v *V2Core, min int, want ...panel.UserTraffic) {
	t.Helper()
	got, err := v.GetUserTrafficSlice("node", min)
	if err != nil || len(got) != len(want) {
		t.Fatalf("got %+v, %v, want %+v", got, err, want)
	}
	for _, w := range want {
		found := false
		for _, g := range got {
			if w == g {
				found = true
			}
		}
		if !found {
			t.Fatalf("got %+v, missing %+v", got, w)
		}
	}
}

func TestTrafficThresholdAndDirections(t *testing.T) {
	v, c := trafficCore(t)
	c.Tx("node|one", 1000)
	expectTraffic(t, v, 1)
	c.Rx("node|one", 1)
	expectTraffic(t, v, 1, panel.UserTraffic{UID: 7, Upload: 1000, Download: 1})
	c.Rx("node|one", 256000)
	expectTraffic(t, v, 1, panel.UserTraffic{UID: 7, Download: 256000})
	c.Tx("node|one", 64)
	expectTraffic(t, v, 0, panel.UserTraffic{UID: 7, Upload: 64})
	expectTraffic(t, v, 0)
}

func TestRemovedUserTraffic(t *testing.T) {
	v, c := trafficCore(t)
	old := c.GetCounter("node|one")
	old.UpCounter.Add(21)
	expectTraffic(t, v, 1)
	if err := v.DelUsers([]panel.UserInfo{{Id: 7, Uuid: "one"}}, "node", nil); err != nil {
		t.Fatal(err)
	}
	if c.Len() != 0 {
		t.Fatal("user still active")
	}
	expectTraffic(t, v, 1, panel.UserTraffic{UID: 7, Upload: 21})
	expectTraffic(t, v, 1)
	addTrafficUser(t, v, 9)
	fresh := c.GetCounter("node|one")
	old.DownCounter.Add(13)
	fresh.UpCounter.Add(1001)
	expectTraffic(t, v, 1, panel.UserTraffic{UID: 7, Download: 13}, panel.UserTraffic{UID: 9, Upload: 1001})
	if err := v.DelUsers([]panel.UserInfo{{Id: 9, Uuid: "one"}}, "node", nil); err != nil {
		t.Fatal(err)
	}
	addTrafficUser(t, v, 7)
	old.UpCounter.Add(19)
	c.Rx("node|one", 1500)
	expectTraffic(t, v, 1, panel.UserTraffic{UID: 7, Upload: 19, Download: 1500})
	expectTraffic(t, v, 0)
}

func TestConcurrentTrafficDrain(t *testing.T) {
	v, c := trafficCore(t)
	s := c.GetCounter("node|one")
	var up, down atomic.Int64
	collect := func() {
		batch, err := v.GetUserTrafficSlice("node", 1)
		if err != nil || len(batch) > 1 {
			t.Errorf("unexpected batch %+v %v", batch, err)
		}
		for _, row := range batch {
			if row.UID != 7 {
				t.Errorf("wrong UID %d", row.UID)
			}
			up.Add(row.Upload)
			down.Add(row.Download)
		}
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			<-start
			for range 25000 {
				s.UpCounter.Add(3)
				s.DownCounter.Add(17)
			}
		})
	}
	for range 2 {
		wg.Go(func() {
			<-start
			for range 1500 {
				collect()
			}
		})
	}
	close(start)
	for range 100 {
		collect()
	}
	if err := v.DelUsers([]panel.UserInfo{{Id: 7, Uuid: "one"}}, "node", nil); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	collect()
	if up.Load() != 300000 || down.Load() != 1700000 {
		t.Fatalf("up=%d down=%d", up.Load(), down.Load())
	}
	expectTraffic(t, v, 0)
}
