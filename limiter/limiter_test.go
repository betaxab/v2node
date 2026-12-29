package limiter

import (
	"sync"
	"testing"
	"time"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/common/rate"
)

func TestSharedLimit(t *testing.T) {
	Init()
	users := []panel.UserInfo{{Id: 1, Uuid: "one", SpeedLimit: 1}, {Id: 2, Uuid: "two", SpeedLimit: 1}}
	l := AddLimiter("hysteria2", "a", users, nil)
	key := format.UserTag("a", "one")
	var wg sync.WaitGroup
	var buckets [64]*rate.DynamicBucket
	start := make(chan struct{})
	for i := range buckets {
		wg.Go(func() {
			<-start
			buckets[i], _ = l.CheckLimit(key, "::ffff:192.0.2.1", false)
		})
	}
	close(start)
	wg.Wait()
	b := buckets[0]
	for _, got := range buckets {
		if got == nil || got != b {
			t.Fatal("concurrent connections did not share a bucket")
		}
	}
	other, _ := l.CheckLimit(format.UserTag("a", "two"), "192.0.2.1", false)
	if b == other {
		t.Fatal("users share a bucket")
	}
	initial := b.Get()
	if initial.Capacity() != 125000 {
		t.Fatal("wrong Mbps conversion")
	}
	initial.Take(100000)
	users[0].DeviceLimit = 2
	l.UpdateUser("a", nil, nil, users[:1])
	if b.Get() != initial {
		t.Fatal("device change reset token budget")
	}
	users[0].SpeedLimit = 3
	l.UpdateUser("a", nil, nil, users[:1])
	if b.Get().Capacity() != 375000 {
		t.Fatal("existing connection retained old limit")
	}
	if err := l.UpdateDynamicSpeedLimit("a", "one", 2, time.Now().Add(time.Hour)); err != nil || b.Get().Capacity() != 250000 {
		t.Fatal("dynamic limit not applied")
	}
	users[0].SpeedLimit = 0
	l.UpdateUser("a", nil, nil, users[:1])
	if err := l.UpdateDynamicSpeedLimit("a", "one", 2, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got, reject := l.CheckLimit(key, "192.0.2.1", false); reject || got != nil || b.Get() != nil {
		t.Fatal("expired limit should leave user active and unlimited")
	}
	users[0].SpeedLimit = 1
	l.UpdateUser("a", nil, nil, users[:1])
	if got, _ := l.CheckLimit(key, "192.0.2.1", false); got != b || b.Get() == nil {
		t.Fatal("did not reuse bucket")
	}
}

func TestConcurrentLimitRefresh(t *testing.T) {
	Init()
	user := panel.UserInfo{Id: 1, Uuid: "one", SpeedLimit: 1, DeviceLimit: 2}
	l := AddLimiter("tuic", "a", []panel.UserInfo{user}, nil)
	key := format.UserTag("a", "one")
	b, _ := l.CheckLimit(key, "192.0.2.1", false)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 500 {
				if got, reject := l.CheckLimit(key, "192.0.2.1", false); reject || got != b || got.Get() == nil {
					t.Error("lost shared bucket")
					return
				}
			}
		})
	}
	for i := range 500 {
		user.SpeedLimit = 1 + i%3
		l.UpdateUser("a", nil, nil, []panel.UserInfo{user})
		l.UpdateAliveList(map[int]int{1: 1})
		l.GetOnlineDevice()
		if err := l.UpdateDynamicSpeedLimit("a", "one", 2, time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	l.UpdateAliveList(map[int]int{1: 2})
	for range 64 {
		wg.Go(func() {
			if _, reject := l.CheckLimit(key, "192.0.2.2", true); !reject {
				t.Error("accepted device over limit")
			}
		})
	}
	wg.Wait()
	l.UpdateUser("a", nil, []panel.UserInfo{user}, nil)
	if _, reject := l.CheckLimit(key, "192.0.2.1", true); !reject {
		t.Fatal("accepted deleted user")
	}
}
