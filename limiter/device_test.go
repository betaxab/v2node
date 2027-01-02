package limiter

import (
	"fmt"
	"sync"
	"testing"

	panel "github.com/wyx2685/v2node/api/v2board"
)

func admitDevice(t *testing.T, l *Limiter, email, ip string) *Device {
	t.Helper()
	a, err := l.Admit(email, ip, false)
	if err != nil || a.Device == nil {
		t.Fatalf("admit %s: %v", ip, err)
	}
	return a.Device
}

func expectOnline(t *testing.T, l *Limiter, want ...panel.OnlineUser) {
	t.Helper()
	got, err := l.GetOnlineDevice()
	if err != nil {
		t.Fatal(err)
	}
	counts := map[panel.OnlineUser]int{}
	for _, item := range *got {
		counts[item]++
	}
	for _, item := range want {
		counts[item]--
	}
	for _, n := range counts {
		if n != 0 {
			t.Fatalf("online %v, want %v", *got, want)
		}
	}
}

func TestDeviceSnapshot(t *testing.T) {
	l := New("tuic", 1)
	defer l.Close()
	email := registerUser(t, l, panel.UserInfo{Id: 7, Uuid: "one", DeviceLimit: 2}, 1)
	ip := panel.OnlineUser{UID: 7, IP: "192.0.2.1"}
	v6 := panel.OnlineUser{UID: 7, IP: "2001:db8::1"}
	a := admitDevice(t, l, email, "::FFFF:c000:201")
	b := admitDevice(t, l, email, ip.IP)
	if a != b {
		t.Fatal("IPv4-mapped address counted twice")
	}
	admitDevice(t, l, email, v6.IP).Release()
	expectOnline(t, l, ip, v6)
	a.Release()
	expectOnline(t, l, ip)
	expectOnline(t, l, ip)
	// 本周期又建了短流，即使长流随后关闭，也要上报本周期的 IP。
	admitDevice(t, l, email, ip.IP).Release()
	b.Release()
	expectOnline(t, l, ip)
	expectOnline(t, l)
	if l.users["a|one"].devices != nil {
		t.Fatal("expired IP index retained")
	}
}

func TestDevicePanelAndSharedIP(t *testing.T) {
	l := New("hysteria2", 2)
	defer l.Close()
	a := registerUser(t, l, panel.UserInfo{Id: 1, Uuid: "a", DeviceLimit: 1}, 1)
	b := registerUser(t, l, panel.UserInfo{Id: 2, Uuid: "b", DeviceLimit: 1}, 2)
	const ip = "192.0.2.1"
	admitDevice(t, l, a, ip).Release()
	expectOnline(t, l, panel.OnlineUser{UID: 1, IP: ip})
	l.UpdateAliveList(map[int]int{1: 1, 2: 1})
	if _, err := l.Admit(b, ip, false); err == nil {
		t.Fatal("another UID bypassed panel limit via same IP")
	}
	if l.users["a|b"].devices != nil {
		t.Fatal("rejection allocated IP state")
	}
	admitDevice(t, l, a, ip).Release()
	l.UpdateAliveList(map[int]int{1: 1})
	admitDevice(t, l, b, ip).Release()
	expectOnline(t, l, panel.OnlineUser{UID: 1, IP: ip}, panel.OnlineUser{UID: 2, IP: ip})
	expectOnline(t, l)
	if _, err := l.Admit(a, ip, false); err == nil {
		t.Fatal("reconnect exception survived an empty report")
	}
}

func TestDeviceConcurrentLimit(t *testing.T) {
	for _, remote := range []int{0, 1} {
		l := New("tuic", 1)
		email := registerUser(t, l, panel.UserInfo{Id: 7, Uuid: "one", DeviceLimit: 2}, 1)
		l.UpdateAliveList(map[int]int{7: remote})
		var wg sync.WaitGroup
		var links [64]*Admission
		start := make(chan struct{})
		for i := range links {
			wg.Go(func() { <-start; links[i], _ = l.Admit(email, fmt.Sprintf("192.0.2.%d", i+1), false) })
		}
		close(start)
		wg.Wait()
		var want []panel.OnlineUser
		for i, a := range links {
			if a != nil {
				want = append(want, panel.OnlineUser{UID: 7, IP: fmt.Sprintf("192.0.2.%d", i+1)})
				a.Device.Release()
			}
		}
		if len(want) != 2-remote {
			t.Fatalf("remote=%d accepted=%d", remote, len(want))
		}
		expectOnline(t, l, want...)
		expectOnline(t, l)
		l.Close()
	}
}

func TestDeviceGenerationAndHotUpdate(t *testing.T) {
	l := New("hysteria2", 1)
	defer l.Close()
	info := panel.UserInfo{Id: 1, Uuid: "one"}
	old := admitDevice(t, l, registerUser(t, l, info, 1), "192.0.2.1")
	email := registerUser(t, l, info, 2)
	a := admitDevice(t, l, email, "192.0.2.1")
	b := admitDevice(t, l, email, "192.0.2.2")
	old.Release()
	info.DeviceLimit = 1
	l.UpdateLimits("a", []panel.UserInfo{info})
	admitDevice(t, l, email, "192.0.2.1").Release()
	b.Release()
	if _, err := l.Admit(email, "192.0.2.3", false); err == nil {
		t.Fatal("old release or hot update lost active IP")
	}
	a.Release()
	admitDevice(t, l, email, "192.0.2.3").Release()
	expectOnline(t, l, panel.OnlineUser{UID: 1, IP: "192.0.2.1"}, panel.OnlineUser{UID: 1, IP: "192.0.2.2"}, panel.OnlineUser{UID: 1, IP: "192.0.2.3"})
}

func TestDeviceReleaseDuringSnapshots(t *testing.T) {
	l := New("tuic", 1)
	defer l.Close()
	email := registerUser(t, l, panel.UserInfo{Id: 7, Uuid: "one", DeviceLimit: 1}, 1)
	ip := panel.OnlineUser{UID: 7, IP: "192.0.2.1"}
	anchor := admitDevice(t, l, email, ip.IP)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				a, err := l.Admit(email, ip.IP, false)
				if err != nil {
					t.Error(err)
					return
				}
				a.Device.Release()
			}
		})
	}
	for range 100 {
		expectOnline(t, l, ip)
	}
	wg.Wait()
	expectOnline(t, l, ip)
	anchor.Release()
	expectOnline(t, l)
}

// 计费按累计值严格超过阈值结算，设备在线按当期新增达到阈值过滤。
func TestDeviceIntervalIndependentOfBilling(t *testing.T) {
	l := New("hysteria2", 1)
	defer l.Close()
	info := panel.UserInfo{Id: 7, Uuid: "one", DeviceLimit: 2}
	email := registerUser(t, l, info, 1)
	const key = "a|one"
	first := admitDevice(t, l, email, "192.0.2.1")
	second := admitDevice(t, l, email, "192.0.2.2")
	var billedUp, billedDown int64
	for _, tc := range []struct {
		up, down             int
		online               int
		billedUp, billedDown int64
	}{
		{128, 128, 0, 0, 0},
		{0, 0, 0, 0, 0},
		{500, 500, 2, 0, 0},
		{0, 0, 0, 0, 0},
		{744, 0, 0, 0, 0},
		{0, 1000, 2, 0, 0},
		{1, 0, 0, 1373, 1628},
		{0, 0, 0, 1373, 1628},
		{3200, 0, 2, 4573, 1628},
	} {
		l.Traffic.Tx(key, tc.up)
		l.Traffic.Rx(key, tc.down)
		l.DrainTraffic(3000, func(uid int, up, down int64) {
			if uid != 7 {
				t.Fatalf("unexpected UID %d", uid)
			}
			billedUp += up
			billedDown += down
		})
		devices, err := l.OnlineDevices(1000)
		if err != nil || len(*devices) != tc.online || billedUp != tc.billedUp || billedDown != tc.billedDown {
			t.Fatalf("step %+v: devices=%v, billed=%d/%d, err=%v", tc, devices, billedUp, billedDown, err)
		}
		if _, err := l.Admit(email, "192.0.2.3", false); err == nil {
			t.Fatal("report filter freed an active IP")
		}
	}
	first.Release()
	second.Release()
}

func TestDeviceIntervalIgnoresRetiredTraffic(t *testing.T) {
	l := New("tuic", 1)
	defer l.Close()
	info := panel.UserInfo{Id: 7, Uuid: "one", DeviceLimit: 1}
	old := admitDevice(t, l, registerUser(t, l, info, 1), "192.0.2.1")
	storage := l.Traffic.GetCounter("a|one")
	storage.UpCounter.Add(1100)
	l.UnregisterUser("a|one")
	email := registerUser(t, l, info, 2)
	fresh := admitDevice(t, l, email, "192.0.2.2")
	storage.DownCounter.Add(50)
	old.Release()
	var billed int64
	l.DrainTraffic(3000, func(uid int, up, down int64) { billed += up + down })
	devices, err := l.OnlineDevices(1000)
	if err != nil || len(*devices) != 0 || billed != 1150 {
		t.Fatalf("retired bytes=%d devices=%v err=%v", billed, devices, err)
	}
	fresh.Release()
	l.UpdateAliveList(map[int]int{7: 1})
	if _, err := l.Admit(email, "192.0.2.2", false); err == nil {
		t.Fatal("filtered IP got a reconnect exception")
	}
}
