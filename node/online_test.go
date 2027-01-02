package node

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/conf"
	"github.com/wyx2685/v2node/limiter"
)

const onlineEmail = "a|one|reg:1"

func newOnlineController(t *testing.T) *Controller {
	t.Helper()
	l := limiter.New("tuic", 1)
	t.Cleanup(l.Close)
	if err := l.RegisterUser(onlineEmail, panel.UserInfo{Id: 7, Uuid: "one", DeviceLimit: 1}); err != nil {
		t.Fatal(err)
	}
	return &Controller{tag: "a", limiter: l, info: &panel.NodeInfo{PullInterval: time.Minute}, userETag: "v1"}
}

func checkOnlineAdmission(t *testing.T, c *Controller, want bool) {
	t.Helper()
	a, err := c.limiter.Admit(onlineEmail, "192.0.2.1", true)
	if err == nil {
		defer a.Finish()
		defer a.Device.Release()
	}
	if (err == nil) != want {
		t.Fatalf("want admitted=%v, got err=%v", want, err)
	}
}

func TestOnlinePollFailureAndRecovery(t *testing.T) {
	replies := []struct {
		status int
		body   string
		admit  bool
	}{
		{503, "", true},
		{200, `{"alive":{"7":1}}`, false},
		{503, `{"alive":{}}`, false},
		{200, `{"alive":{"7":null}}`, false},
		{200, `{"alive":{}}`, true},
		{200, `{"alive":{"7":1}}`, false},
	}
	var poll atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/config", "/api/v1/server/UniProxy/user":
			w.WriteHeader(http.StatusNotModified)
		case "/api/v1/server/UniProxy/alivelist":
			i := int(poll.Add(1)) - 1
			if i >= len(replies) {
				t.Error("extra poll")
				w.WriteHeader(500)
				return
			}
			w.WriteHeader(replies[i].status)
			io.WriteString(w, replies[i].body)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer s.Close()
	c := newOnlineController(t)
	api, err := panel.New(&conf.NodeConfig{APIHost: s.URL})
	if err != nil {
		t.Fatal(err)
	}
	c.apiClient = api
	for i, reply := range replies {
		if err := c.nodeInfoMonitor(t.Context()); err != nil {
			t.Fatal(err)
		}
		if int(poll.Load()) != i+1 {
			t.Fatal("online list not requested")
		}
		checkOnlineAdmission(t, c, reply.admit)
	}
}

func TestOnlineSnapshotLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newOnlineController(t)
		full := func() { c.updateAliveList(map[int]int{7: 1}, time.Now()) }
		full()
		time.Sleep(2 * time.Minute)
		checkOnlineAdmission(t, c, false)
		full()
		time.Sleep(2 * time.Minute)
		c.updateAliveList(nil, time.Now())
		time.Sleep(time.Minute - time.Millisecond)
		synctest.Wait()
		checkOnlineAdmission(t, c, false)
		time.Sleep(time.Millisecond)
		synctest.Wait()
		checkOnlineAdmission(t, c, true)
		// 面板快照过期不影响本地活跃流的名额。
		a, err := c.limiter.Admit(onlineEmail, "192.0.2.2", true)
		if err != nil {
			t.Fatal(err)
		}
		checkOnlineAdmission(t, c, false)
		full()
		if a.Registration.Err() != nil {
			t.Fatal("active registration cancelled")
		}
		a.Device.Release()
		a.Finish()
		checkOnlineAdmission(t, c, false)
		c.updateAliveList(map[int]int{}, time.Now())
		checkOnlineAdmission(t, c, true)
		c.updateAliveList(map[int]int{7: 1}, time.Now().Add(-4*time.Minute))
		checkOnlineAdmission(t, c, true)
	})
}
