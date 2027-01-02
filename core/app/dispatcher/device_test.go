package dispatcher

import (
	"context"
	"testing"
	"testing/synctest"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/limiter"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport"
)

func BenchmarkDeviceFlow(b *testing.B) {
	l := limiter.New("tuic", 1)
	defer l.Close()
	registerTestUser(b, l, panel.UserInfo{Id: 7, Uuid: "one", DeviceLimit: 2}, 1)
	email := format.RegistrationEmail("a|one", 1)
	b.ReportAllocs()
	for b.Loop() {
		a, err := l.Admit(email, "192.0.2.1", false)
		if err != nil {
			b.Fatal(err)
		}
		_, release := bindLink(a, context.Background(), func() {})
		release()
		a.Finish()
	}
}

func TestDeviceAcrossReports(t *testing.T) {
	d := testLinks(t, nil)
	l := d.Node("a")
	email := format.RegistrationEmail("a|one", 1)
	l.UpdateLimits("a", []panel.UserInfo{{Id: 7, Uuid: "one", DeviceLimit: 1}})
	open := func(ip string) func() {
		t.Helper()
		a, err := l.Admit(email, ip, true)
		if err != nil {
			t.Fatal(err)
		}
		_, release := bindLink(a, context.Background(), func() {})
		return release
	}
	check := func(ip string) {
		t.Helper()
		devices, err := l.GetOnlineDevice()
		if err != nil {
			t.Fatal(err)
		}
		if ip == "" && len(*devices) == 0 {
			return
		}
		if len(*devices) != 1 || (*devices)[0] != (panel.OnlineUser{UID: 7, IP: ip}) {
			t.Fatalf("devices %v, want %q", *devices, ip)
		}
	}
	a, b := open("::ffff:192.0.2.1"), open("192.0.2.1")
	check("192.0.2.1")
	a()
	a() // 重复清理不能减掉另一条流的引用。
	check("192.0.2.1")
	if _, err := l.Admit(email, "192.0.2.2", true); err == nil {
		t.Fatal("second IP accepted with a live flow")
	}
	b()
	open("192.0.2.2")()
	check("192.0.2.2")
	check("")
}

func TestDispatchDeviceLifetime(t *testing.T) {
	compareDispatchers(t, checkDispatchDeviceLifetime)
}

func checkDispatchDeviceLifetime(t *testing.T, variant dispatcherVariant) {
	for _, path := range []string{"Dispatch", "DispatchLink"} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				end := make(chan struct{})
				d := testLinks(t, func(context.Context, *transport.Link) { <-end })
				node := d.Node("a")
				node.UpdateLimits("a", []panel.UserInfo{{Id: 7, Uuid: "one", DeviceLimit: 1}})
				dest := net.TCPDestination(net.LocalHostIP, 443)
				email := format.RegistrationEmail("a|one", 1)
				ctx := session.ContextWithInbound(t.Context(), &session.Inbound{Tag: "a", Source: dest, User: &protocol.MemoryUser{Email: email}})
				dispatch := variant.make(t, d)
				go func() {
					if path == "Dispatch" {
						if _, err := dispatch.Dispatch(ctx, dest); err != nil {
							t.Error(err)
						}
					} else if err := dispatch.DispatchLink(ctx, dest, &transport.Link{}); err != nil {
						t.Error(err)
					}
				}()
				synctest.Wait()
				_, err := node.Admit(email, "192.0.2.2", true)
				close(end)
				synctest.Wait()
				if err == nil {
					t.Fatal("additional IP allowed while handler was active")
				}
				next, err := node.Admit(email, "192.0.2.2", true)
				if err != nil {
					t.Fatalf("slot retained after handler returned: %v", err)
				}
				next.Device.Release()
				next.Finish()
				d.RemoveNode("a")
				select {
				case <-node.Drained():
				default:
					t.Fatal("dispatch reference retained after handler returned")
				}
			})
		})
	}
}
