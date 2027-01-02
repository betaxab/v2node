package limiter

import (
	"bytes"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/common/rate"
	"github.com/xtls/xray-core/common/buf"
)

func registerUser(t testing.TB, l *Limiter, user panel.UserInfo, generation uint64) string {
	t.Helper()
	email := format.RegistrationEmail(format.UserTag("a", user.Uuid), generation)
	if err := l.RegisterUser(email, user); err != nil {
		t.Fatal(err)
	}
	return email
}

func TestSharedLimit(t *testing.T) {
	users := []panel.UserInfo{{Id: 1, Uuid: "one", SpeedLimit: 1}, {Id: 2, Uuid: "two", SpeedLimit: 1}}
	l := New("hysteria2", len(users))
	defer l.Close()
	email := registerUser(t, l, users[0], 1)
	otherEmail := registerUser(t, l, users[1], 2)
	var wg sync.WaitGroup
	var links [64]*Admission
	start := make(chan struct{})
	for i := range links {
		wg.Go(func() {
			<-start
			links[i], _ = l.Admit(email, "::ffff:192.0.2.1", false)
		})
	}
	close(start)
	wg.Wait()
	first := links[0]
	for _, got := range links {
		if got == nil || got.Bucket == nil || got.Bucket != first.Bucket || got.Registration != first.Registration || got.Storage != first.Storage {
			t.Fatal("concurrent connections did not share registration, counter and bucket")
		}
	}
	b := first.Bucket
	other, err := l.Admit(otherEmail, "192.0.2.1", false)
	if err != nil || b == other.Bucket {
		t.Fatal("users share a bucket")
	}
	initial := b.Get()
	if initial.Capacity() != 125000 {
		t.Fatal("wrong Mbps conversion")
	}
	initial.Take(100000)
	users[0].DeviceLimit = 2
	l.UpdateLimits("a", users[:1])
	if b.Get() != initial {
		t.Fatal("device change reset token budget")
	}
	users[0].SpeedLimit = 3
	l.UpdateLimits("a", users[:1])
	if b.Get().Capacity() != 375000 {
		t.Fatal("existing connection retained old limit")
	}
	if err := l.UpdateDynamicSpeedLimit("a", "one", 2, time.Now().Add(time.Hour)); err != nil || b.Get().Capacity() != 250000 {
		t.Fatal("dynamic limit not applied")
	}
	users[0].SpeedLimit = 0
	l.UpdateLimits("a", users[:1])
	if err := l.UpdateDynamicSpeedLimit("a", "one", 2, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got, err := l.Admit(email, "192.0.2.1", false); err != nil || got.Bucket != nil || b.Get() != nil {
		t.Fatal("expired limit should leave user active and unlimited")
	}
	users[0].SpeedLimit = 1
	l.UpdateLimits("a", users[:1])
	if got, err := l.Admit(email, "192.0.2.1", false); err != nil || got.Registration != first.Registration || got.Registration.Err() != nil || got.Bucket != b || b.Get() == nil {
		t.Fatal("did not reuse bucket")
	}
}

func TestConcurrentLimitRefresh(t *testing.T) {
	user := panel.UserInfo{Id: 1, Uuid: "one", SpeedLimit: 1, DeviceLimit: 2}
	l := New("tuic", 1)
	defer l.Close()
	email := registerUser(t, l, user, 1)
	first, err := l.Admit(email, "192.0.2.1", false)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 500 {
				if got, err := l.Admit(email, "192.0.2.1", false); err != nil || got.Bucket != first.Bucket || got.Bucket.Get() == nil {
					t.Error("lost shared bucket")
					return
				}
			}
		})
	}
	for i := range 500 {
		user.SpeedLimit = 1 + i%3
		l.UpdateLimits("a", []panel.UserInfo{user})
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
			if _, err := l.Admit(email, "192.0.2.2", true); err == nil {
				t.Error("accepted device over limit")
			}
		})
	}
	wg.Wait()
	l.UnregisterUser(format.UserTagFromEmail(email))
	if _, err := l.Admit(email, "192.0.2.1", true); err == nil {
		t.Fatal("accepted deleted user")
	}
}

func TestLazyRegistration(t *testing.T) {
	l := New("hysteria2", 1)
	defer l.Close()
	info := panel.UserInfo{Id: 7, Uuid: "one", DeviceLimit: 1, SpeedLimit: 2}
	key := format.UserTag("a", info.Uuid)
	email := registerUser(t, l, info, 1)
	l.UpdateAliveList(map[int]int{7: 1})
	l.UpdateLimits("a", []panel.UserInfo{info})
	if err := l.UpdateDynamicSpeedLimit("a", info.Uuid, 1, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Admit(email, "192.0.2.2", false); err == nil {
		t.Fatal("device limit bypassed")
	}
	u := l.users[key]
	if u.ctx != nil || u.cancel != nil || u.bucket != nil || u.dynamic.timer != nil || l.Traffic.Len() != 0 {
		t.Fatal("rejected connection allocated per-user resources")
	}
	if devices, _ := l.GetOnlineDevice(); len(*devices) != 0 {
		t.Fatal("rejected IP recorded")
	}
	l.UnregisterUser(key)
	l.UnregisterUser(key)
	next := registerUser(t, l, info, 2)
	if _, err := l.Admit(email, "192.0.2.2", false); err == nil || l.users[key].ctx != nil {
		t.Fatal("old generation activated a new registration")
	}
	link, err := l.Admit(next, "::ffff:192.0.2.2", false)
	if err != nil || link.Bucket.Get().Capacity() != 250000 {
		t.Fatal("new generation inherited old limits")
	}
	if devices, _ := l.GetOnlineDevice(); len(*devices) != 1 || (*devices)[0].IP != "192.0.2.2" {
		t.Fatal("missing normalized IP")
	}
	l.UpdateAliveList(map[int]int{7: 1})
	if again, err := l.Admit(next, "192.0.2.2", false); err != nil || again.Registration != link.Registration {
		t.Fatal("previously online IP rejected or cancellation context changed")
	}
}

func TestFirstAdmissionRacesRemoval(t *testing.T) {
	l := New("tuic", 1)
	defer l.Close()
	info := panel.UserInfo{Id: 7, Uuid: "one", SpeedLimit: 1}
	key := format.UserTag("a", info.Uuid)
	for i := range 100 {
		email := registerUser(t, l, info, uint64(2*i+1))
		start := make(chan struct{})
		var wg sync.WaitGroup
		var links [8]*Admission
		for j := range links {
			wg.Go(func() {
				<-start
				links[j], _ = l.Admit(email, "192.0.2.1", false)
			})
		}
		close(start)
		l.UnregisterUser(key)
		newInfo := panel.UserInfo{Id: 9, Uuid: "one", SpeedLimit: 2}
		next := registerUser(t, l, newInfo, uint64(2*i+2))
		wg.Wait()
		if l.Traffic.Len() != 0 || l.users[key].ctx != nil {
			t.Fatal("racing connection resurrected a counter or activated the new user")
		}
		if devices, _ := l.GetOnlineDevice(); len(*devices) != 0 {
			t.Fatal("stale IP remained online")
		}
		fresh, err := l.Admit(next, "192.0.2.2", false)
		if err != nil {
			t.Fatal(err)
		}
		var want int64
		for _, link := range links {
			if link == nil {
				continue
			}
			if link.Registration.Err() == nil || link.Storage == fresh.Storage || link.Bucket == fresh.Bucket {
				t.Fatal("old connection survived or shared new resources")
			}
			link.Storage.UpCounter.Add(1)
			want++
		}
		l.UpdateLimits("a", []panel.UserInfo{info})
		if fresh.Registration.Err() != nil || fresh.Bucket.Get().Capacity() != 250000 {
			t.Fatal("new user affected by old limits or cancellation")
		}
		var got int64
		l.DrainTraffic(1000, func(uid int, up, down int64) {
			if uid != info.Id {
				t.Fatalf("late upload attributed to UID %d", uid)
			}
			got += up
		})
		if got != want {
			t.Fatalf("late upload = %d, want %d", got, want)
		}
		l.UnregisterUser(key)
	}
}

func TestDynamicLimitExpiresDuringWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := New("tuic", 1)
		defer l.Close()
		user := panel.UserInfo{Id: 1, Uuid: "one"}
		email := registerUser(t, l, user, 1)
		if err := l.UpdateDynamicSpeedLimit("a", "one", 1, time.Now().Add(3*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		link, err := l.Admit(email, "192.0.2.1", false)
		if err != nil {
			t.Fatal(err)
		}
		link.Bucket.Get().Take(125000)
		var dst bytes.Buffer
		w := rate.NewRateLimitWriter(link.Registration, buf.NewWriter(&dst), link.Bucket)
		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(make([]byte, 1250))}) }()
		synctest.Wait()
		time.Sleep(time.Millisecond)
		if err := l.UpdateDynamicSpeedLimit("a", "one", 1, start.Add(5*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		user.SpeedLimit = 2
		l.UpdateLimits("a", []panel.UserInfo{user})
		if err := <-done; err != nil || time.Since(start) != 5*time.Millisecond || dst.Len() != 1250 {
			t.Fatalf("write delay=%v bytes=%d err=%v", time.Since(start), dst.Len(), err)
		}
		if got := link.Bucket.Get(); got == nil || got.Capacity() != 250000 || got.Available() != 248750 {
			t.Fatal("expiry did not restore the latest plan and charge the waiting write once")
		}
		user.SpeedLimit = 0
		l.UpdateLimits("a", []panel.UserInfo{user})
		if err := l.UpdateDynamicSpeedLimit("a", "one", 1, time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if link.Bucket.Get() != nil || link.Registration.Err() != nil {
			t.Fatal("expired dynamic limit did not restore unlimited service")
		}
	})
}

func TestStaleDynamicLimitExpiry(t *testing.T) {
	l := New("tuic", 1)
	defer l.Close()
	user := panel.UserInfo{Id: 1, Uuid: "one", SpeedLimit: 10}
	key := format.UserTag("a", user.Uuid)
	admit := func(generation uint64) *Admission {
		t.Helper()
		link, err := l.Admit(registerUser(t, l, user, generation), "192.0.2.1", false)
		if err != nil {
			t.Fatal(err)
		}
		return link
	}
	set := func(mbps int) *dynamicLimit {
		t.Helper()
		if err := l.UpdateDynamicSpeedLimit("a", "one", mbps, time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		return l.users[key].dynamic
	}
	old := admit(1)
	u := l.users[key]
	first := set(1)
	second := set(2)
	// 模拟旧定时器的回调已经开始，但在获取锁之前发生续期或重加。
	l.expireLimit(u, first)
	if old.Bucket.Get().Capacity() != 250000 {
		t.Fatal("stale expiry removed renewed limit")
	}
	l.UnregisterUser(key)
	fresh := admit(2)
	set(3)
	l.expireLimit(u, second)
	if old.Registration.Err() == nil || fresh.Registration.Err() != nil || fresh.Bucket.Get().Capacity() != 375000 {
		t.Fatal("old expiry affected new registration")
	}
}

func TestAliveExpiryDuringRefreshAndClose(t *testing.T) {
	l := New("tuic", 1)
	email := registerUser(t, l, panel.UserInfo{Id: 7, Uuid: "one", DeviceLimit: 1}, 1)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 100 {
				l.UpdateAliveListFor(map[int]int{7: 1}, time.Nanosecond)
				if a, err := l.Admit(email, "192.0.2.1", true); err == nil {
					a.Device.Release()
					a.Finish()
				}
			}
		})
	}
	wg.Wait()
	l.UpdateAliveListFor(map[int]int{7: 1}, time.Hour)
	if _, err := l.Admit(email, "192.0.2.2", true); err == nil {
		t.Fatal("fresh snapshot lost")
	}
	l.Close()
	l.UpdateAliveListFor(map[int]int{7: 1}, time.Hour)
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.aliveTimer != nil || l.aliveList != nil {
		t.Fatal("closed limiter retained snapshot or timer")
	}
}
