package node

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/conf"
	"github.com/wyx2685/v2node/core"
	"github.com/wyx2685/v2node/limiter"
)

func TestUserUpdateBeforeAliveTimeout(t *testing.T) {
	var polls, alive atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/config":
			w.WriteHeader(http.StatusNotModified)
		case "/api/v1/server/UniProxy/user":
			tag := r.Header.Get("If-None-Match")
			if polls.Add(1) == 1 {
				if tag != "v1" {
					t.Errorf("first tag=%q", tag)
				}
				w.Header().Set("ETag", "v2")
				io.WriteString(w, `{"users":[{"id":1,"uuid":"one","speed_limit":2,"device_limit":1}]}`)
				return
			}
			if tag != "v2" {
				t.Errorf("second tag=%q", tag)
			}
			w.WriteHeader(http.StatusNotModified)
		case "/api/v1/server/UniProxy/alivelist":
			if alive.Add(1) == 1 {
				<-r.Context().Done()
				return
			}
			io.WriteString(w, `{"alive":{}}`)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer s.Close()
	retry := 0
	api, err := panel.New(&conf.NodeConfig{APIHost: s.URL, Timeout: 1, RetryCount: &retry})
	if err != nil {
		t.Fatal(err)
	}
	u := panel.UserInfo{Id: 1, Uuid: "one", SpeedLimit: 10}
	l := limiter.New("tuic", 1)
	defer l.Close()
	const email = "a|one|reg:1"
	if err := l.RegisterUser(email, u); err != nil {
		t.Fatal(err)
	}
	c := &Controller{apiClient: api, limiter: l, userList: []panel.UserInfo{u}, tag: "a", userETag: "v1"}
	if err := c.nodeInfoMonitor(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("alive timeout=%v", err)
	}
	if err := c.nodeInfoMonitor(t.Context()); err != nil {
		t.Fatal(err)
	}
	a, err := l.Admit(email, "192.0.2.1", true)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Finish()
	defer a.Device.Release()
	if got := a.Bucket.Get().Capacity(); got != 250000 {
		t.Fatalf("rate=%d B/s", got)
	}
	if _, err := l.Admit(email, "192.0.2.2", true); err == nil {
		t.Fatal("device limit not applied")
	}
}

// 模拟入站逐个提交变更，中途失败前已完成的注册和注销继续有效。
type syncManager struct {
	l                *limiter.Limiter
	generation       uint64
	failAdd, failDel bool
}

func (m *syncManager) AddUsers(p *core.AddUsersParams) (int, error) {
	for i, u := range p.Users {
		if m.failAdd && i == 1 {
			m.failAdd = false
			return i, context.DeadlineExceeded
		}
		key := format.UserTag(p.Tag, u.Uuid)
		if _, _, ok := m.l.Registration(key); ok {
			return i, errors.New("duplicate")
		}
		m.generation++
		if err := m.l.RegisterUser(format.RegistrationEmail(key, m.generation), u); err != nil {
			return i, err
		}
	}
	return len(p.Users), nil
}

func (m *syncManager) DelUsers(users []panel.UserInfo, tag string, _ *panel.NodeInfo) error {
	for i, u := range users {
		if m.failDel && i == 1 {
			m.failDel = false
			return context.DeadlineExceeded
		}
		m.l.UnregisterUser(format.UserTag(tag, u.Uuid))
	}
	return nil
}

func TestUserSyncPartialRetry(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		name := "retry"
		if rollback {
			name = "rollback"
		}
		t.Run(name, func(t *testing.T) {
			l := limiter.New("tuic", 3)
			defer l.Close()
			m := &syncManager{l: l}
			c := &Controller{tag: "a", limiter: l}
			old := &panel.UserListBody{ETag: "v1", Users: []panel.UserInfo{{Id: 1, Uuid: "same"}, {Id: 2, Uuid: "old"}, {Id: 3, Uuid: "keep", SpeedLimit: 10}}}
			next := &panel.UserListBody{ETag: "v2", Users: []panel.UserInfo{{Id: 4, Uuid: "same"}, {Id: 5, Uuid: "new"}, {Id: 3, Uuid: "keep", SpeedLimit: 2}}}
			if err := c.applyUserList(m, &panel.UserListBody{ETag: old.ETag, Users: slices.Clone(old.Users)}); err != nil {
				t.Fatal(err)
			}
			open := func(key string) *limiter.Admission {
				t.Helper()
				email, _, _ := l.Registration("a|" + key)
				a, err := l.Admit(email, "192.0.2.1", true)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(a.Finish)
				t.Cleanup(a.Device.Release)
				return a
			}
			original := open("same")
			original.Storage.UpCounter.Add(7)
			keep := open("keep")
			m.failDel, m.failAdd = true, true
			if err := c.applyUserList(m, next); err == nil || c.userETag != "" || len(c.userList) != 2 {
				t.Fatalf("partial delete: %v %+v", err, c.userList)
			}
			if err := c.applyUserList(m, next); err == nil || c.userETag != "" || len(c.userList) != 2 {
				t.Fatalf("partial add: %v %+v", err, c.userList)
			}
			if original.Registration.Err() == nil {
				t.Fatal("original registration not cancelled")
			}
			replacement := open("same")
			replacement.Storage.DownCounter.Add(9)
			target := next
			wantRate := int64(250000)
			if rollback {
				target = old
				wantRate = 1250000
			}
			if err := c.applyUserList(m, target); err != nil {
				t.Fatal(err)
			}
			if c.userETag != target.ETag || !slices.Equal(c.userList, target.Users) {
				t.Fatalf("unexpected state %q %+v", c.userETag, c.userList)
			}
			if keep.Registration.Err() != nil || keep.Bucket.Get().Capacity() != wantRate {
				t.Fatal("unchanged registration lost or rate stale")
			}
			if (replacement.Registration.Err() != nil) != rollback {
				t.Fatal("wrong replacement lifetime")
			}
			if _, uid, ok := l.Registration("a|same"); !ok || uid != target.Users[0].Id {
				t.Fatalf("wrong uid %d", uid)
			}
			if err := c.applyUserList(m, &panel.UserListBody{ETag: "empty", Users: []panel.UserInfo{}}); err != nil {
				t.Fatal(err)
			}
			if keep.Registration.Err() == nil || c.userETag != "empty" || len(c.userList) != 0 {
				t.Fatal("empty list not applied")
			}
			for _, u := range target.Users {
				if _, _, ok := l.Registration("a|" + u.Uuid); ok {
					t.Fatalf("user %d still registered", u.Id)
				}
			}
			rows := l.TakeTraffic(0)
			if len(rows) != 2 || !slices.Contains(rows, panel.UserTraffic{UID: 1, Upload: 7}) || !slices.Contains(rows, panel.UserTraffic{UID: 4, Download: 9}) {
				t.Fatalf("traffic %+v", rows)
			}
		})
	}
}
