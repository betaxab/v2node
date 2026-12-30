package dispatcher

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/limiter"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
)

// 用 -benchtime=1x 比较 GC 后的存活量。只模拟节点用户索引、准入和流绑定，
// 不计面板列表、Xray 协议对象、传输缓冲区或真实网络连接。
func BenchmarkUserMemory(b *testing.B) {
	for _, tc := range []struct{ users, flows int }{
		{10000, 0}, {50000, 0}, {100000, 0}, {10000, 1000}, {10000, 10000},
	} {
		b.Run(fmt.Sprintf("users=%d/flows=%d", tc.users, tc.flows), func(b *testing.B) {
			users := make([]panel.UserInfo, tc.users)
			for i := range users {
				users[i] = panel.UserInfo{Id: i + 1, Uuid: fmt.Sprintf("00000000-0000-4000-8000-%012d", i), SpeedLimit: 10}
			}
			for range b.N {
				var before, after runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&before)
				d := &DefaultDispatcher{}
				node := d.EnsureNode("bench", "hysteria2", len(users))
				for i, user := range users {
					key := format.UserTag("bench", user.Uuid)
					if err := node.RegisterUser(format.RegistrationEmail(key, uint64(i+1)), user); err != nil {
						b.Fatal(err)
					}
				}
				release := make([]func(), tc.flows)
				for i := range release {
					user := users[i%1000]
					email := format.RegistrationEmail(format.UserTag("bench", user.Uuid), uint64(user.Id))
					link, err := d.trackLink(&session.Inbound{Tag: "bench", User: &protocol.MemoryUser{Email: email}, Source: net.UDPDestination(net.LocalHostIP, 443)})
					if err != nil {
						b.Fatal(err)
					}
					_, release[i] = bindLink(link, context.Background(), func() {})
				}
				runtime.GC()
				runtime.ReadMemStats(&after)
				runtime.KeepAlive(users)
				runtime.KeepAlive(d)
				b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc), "live-B")
				b.ReportMetric(float64(after.HeapObjects-before.HeapObjects), "objects")
				b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc), "alloc-B")
				if stat, err := os.ReadFile("/proc/self/statm"); err == nil {
					var total, rss int
					if _, err := fmt.Sscan(string(stat), &total, &rss); err == nil {
						b.ReportMetric(float64(rss*os.Getpagesize()), "rss-B")
					}
				}
				for _, stop := range release {
					stop()
				}
				d.Close()
			}
		})
	}
}

// 每轮建立一万条流，分别模拟正常释放和注销触发的并发中断。
// 用固定轮数对比首轮与末轮采集、GC 之后的堆占用。
func BenchmarkUserChurn(b *testing.B) {
	const flows = 10000
	for _, tc := range []struct {
		users  int
		revoke bool
	}{{1000, false}, {1, true}, {1000, true}} {
		b.Run(fmt.Sprintf("users=%d/revoke=%t", tc.users, tc.revoke), func(b *testing.B) {
			node := limiter.New("tuic", tc.users)
			defer node.Close()
			keys := make([]string, tc.users)
			emails := make([]string, tc.users)
			var elapsed time.Duration
			for round := range b.N {
				if round == 0 || tc.revoke {
					for i := range keys {
						user := panel.UserInfo{Id: i + 1, Uuid: fmt.Sprintf("user-%d", i)}
						keys[i] = format.UserTag("bench", user.Uuid)
						emails[i] = format.RegistrationEmail(keys[i], uint64(round+1))
						if err := node.RegisterUser(emails[i], user); err != nil {
							b.Fatal(err)
						}
					}
				}
				var callbacks sync.WaitGroup
				interrupt := func() {}
				if tc.revoke {
					callbacks.Add(flows)
					interrupt = callbacks.Done
				}
				release := make([]func(), flows)
				for i := range release {
					link, err := node.Admit(emails[i%len(emails)], "192.0.2.1", false)
					if err != nil {
						b.Fatal(err)
					}
					link.Storage.UpCounter.Add(1)
					_, release[i] = bindLink(link, context.Background(), interrupt)
				}
				if tc.revoke {
					start := time.Now()
					for _, key := range keys {
						node.UnregisterUser(key)
					}
					callbacks.Wait()
					elapsed += time.Since(start)
				}
				for _, stop := range release {
					stop()
				}
				var total int64
				node.DrainTraffic(0, func(_ int, up, _ int64) { total += up })
				if total != flows {
					b.Fatalf("uploaded %d, want %d", total, flows)
				}
				node.GetOnlineDevice()
				if devices, _ := node.GetOnlineDevice(); len(*devices) != 0 {
					b.Fatal("online devices retained after rotation")
				}
				runtime.GC()
				if round == 0 || round == b.N-1 {
					var stats runtime.MemStats
					runtime.ReadMemStats(&stats)
					if round == 0 {
						b.ReportMetric(float64(stats.HeapAlloc), "first-B")
					}
					b.ReportMetric(float64(stats.HeapAlloc), "last-B")
					b.ReportMetric(float64(runtime.NumGoroutine()), "goroutines")
				}
			}
			if tc.revoke {
				b.ReportMetric(float64(elapsed.Microseconds())/float64(b.N), "revoke-us/op")
			}
		})
	}
}
