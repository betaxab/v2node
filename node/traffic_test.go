package node

import (
	"context"
	"encoding/json/v2"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/common/task"
	"github.com/wyx2685/v2node/conf"
	"github.com/wyx2685/v2node/limiter"
)

func TestPendingTraffic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		fresh  []panel.UserTraffic
		want   map[int][2]int64
	}{
		{"idle", 200, nil, map[int][2]int64{7: {80, 20}, 8: {0, 100}}},
		{"merge", 200, []panel.UserTraffic{{UID: 7, Upload: 10, Download: 30}, {UID: 9, Download: 5}},
			map[int][2]int64{7: {90, 50}, 8: {0, 100}, 9: {0, 5}}},
		{"unconfirmed", 503, nil, map[int][2]int64{7: {80, 20}, 8: {0, 100}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var requests []map[int][2]int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var data map[int][2]int64
				if err := json.UnmarshalRead(r.Body, &data); err != nil {
					t.Error(err)
				}
				mu.Lock()
				requests = append(requests, data)
				mu.Unlock()
				w.WriteHeader(tc.status)
				io.WriteString(w, `{"data":true}`)
			}))
			defer server.Close()
			api, err := panel.New(&conf.NodeConfig{APIHost: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			c := &Controller{apiClient: api}
			// 模拟采集完成后、请求发出前取消。旧 UID 的迟到尾量仍归原用户。
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			c.pushTraffic(ctx, []panel.UserTraffic{{UID: 7, Upload: 80}}, false)
			c.pushTraffic(ctx, []panel.UserTraffic{{UID: 7, Download: 20}, {UID: 8, Download: 100}}, false)
			c.pushTraffic(ctx, nil, false)
			if len(c.pendingTraffic) != 2 {
				t.Fatalf("pending=%v", c.pendingTraffic)
			}
			c.pushTraffic(t.Context(), tc.fresh, false)
			if c.pendingTraffic != nil {
				t.Fatalf("batch retained after send: %v", c.pendingTraffic)
			}
			c.pushTraffic(t.Context(), nil, false)
			c.pushTraffic(t.Context(), []panel.UserTraffic{{UID: 7, Download: 42}}, false)
			mu.Lock()
			defer mu.Unlock()
			if len(requests) != 2 || !maps.Equal(requests[0], tc.want) || !maps.Equal(requests[1], map[int][2]int64{7: {0, 42}}) {
				t.Fatalf("requests=%v", requests)
			}
		})
	}
}

func TestFinalTraffic(t *testing.T) {
	var mu sync.Mutex
	var requests []map[int][2]int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data map[int][2]int64
		if r.URL.Path != "/api/v1/server/UniProxy/push" || json.UnmarshalRead(r.Body, &data) != nil {
			t.Error("unexpected shutdown request")
		}
		mu.Lock()
		requests = append(requests, data)
		mu.Unlock()
		io.WriteString(w, `{"data":true}`)
	}))
	defer server.Close()
	api, err := panel.New(&conf.NodeConfig{APIHost: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	l := limiter.New("tuic", 2)
	c := &Controller{apiClient: api, limiter: l, pendingTraffic: []panel.UserTraffic{{UID: 7, Upload: 1001}}}
	admit := func(uid int, gen uint64) *limiter.Admission {
		email := format.RegistrationEmail("a|one", gen)
		if err := l.RegisterUser(email, panel.UserInfo{Id: uid, Uuid: "one"}); err != nil {
			t.Fatal(err)
		}
		a, err := l.Admit(email, "127.0.0.2", true)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	old := admit(7, 1)
	old.Storage.UpCounter.Add(50)
	l.UnregisterUser("a|one")
	fresh := admit(9, 2)
	fresh.Storage.DownCounter.Add(30)
	l.Close()
	l.Close()
	select {
	case <-l.Drained():
		t.Fatal("dispatch marked finished before handlers returned")
	default:
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.flushTraffic(t.Context())
	}()
	old.Storage.DownCounter.Add(10)
	old.Device.Release()
	old.Finish()
	fresh.Storage.UpCounter.Add(20)
	fresh.Device.Release()
	fresh.Finish()
	<-done
	c.flushTraffic(t.Context())
	mu.Lock()
	defer mu.Unlock()
	want := map[int][2]int64{7: {1051, 10}, 9: {20, 30}}
	if len(requests) != 1 || !maps.Equal(requests[0], want) || c.pendingTraffic != nil {
		t.Fatalf("requests=%v pending=%v", requests, c.pendingTraffic)
	}
}

func TestFinalTrafficUsesRemainingBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := limiter.New("tuic", 1)
		email := format.RegistrationEmail("a|one", 1)
		if err := l.RegisterUser(email, panel.UserInfo{Id: 7, Uuid: "one"}); err != nil {
			t.Fatal(err)
		}
		a, err := l.Admit(email, "127.0.0.2", true)
		if err != nil {
			t.Fatal(err)
		}
		a.Storage.UpCounter.Add(42)
		c := &Controller{limiter: l}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		time.Sleep(4 * time.Second) // 模拟停止任务和移除入站已占用的时间。
		l.Close()
		c.flushTraffic(ctx)
		if elapsed := time.Since(start); elapsed != 5*time.Second {
			t.Fatalf("final collection exceeded shared deadline: %v", elapsed)
		}
		a.Device.Release()
		a.Finish()
		c.flushTraffic(ctx) // 调度已结束，过期的结算也不能再提取流量。
		if got := l.TakeTraffic(0); len(got) != 1 || got[0].Upload != 42 {
			t.Fatalf("expired collection drained traffic: %v", got)
		}
	})
}

func TestFinalTrafficAfterInFlightReport(t *testing.T) {
	started, confirm := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var reports [][2]int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data map[int][2]int64
		if err := json.UnmarshalRead(r.Body, &data); err != nil {
			t.Error(err)
		}
		mu.Lock()
		reports = append(reports, data[7])
		first := len(reports) == 1
		mu.Unlock()
		if first {
			close(started)
			select {
			case <-confirm:
			case <-r.Context().Done():
				t.Error("premature cancellation")
			}
		}
		io.WriteString(w, `{"data":true}`)
	}))
	defer server.Close()
	api, err := panel.New(&conf.NodeConfig{APIHost: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	l := limiter.New("tuic", 1)
	if err := l.RegisterUser(format.RegistrationEmail("a|one", 1), panel.UserInfo{Id: 7, Uuid: "one"}); err != nil {
		t.Fatal(err)
	}
	c := &Controller{apiClient: api, limiter: l, info: &panel.NodeInfo{Common: &panel.CommonNode{BaseConfig: &panel.BaseConfig{NodeReportMinTraffic: 1}}}}
	l.Traffic.Tx("a|one", 1001)
	report := &task.Task{Interval: time.Minute, StopGrace: 2 * time.Second, Execute: c.reportUserTrafficTask}
	report.Start(true)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("report not started")
	}
	report.Close()
	l.Traffic.Rx("a|one", 42)
	close(confirm)
	report.Wait()
	l.Close()
	c.flushTraffic(t.Context())
	mu.Lock()
	defer mu.Unlock()
	if len(reports) != 2 || reports[0] != [2]int64{1001, 0} || reports[1] != [2]int64{0, 42} {
		t.Fatalf("reports=%v", reports)
	}
}
