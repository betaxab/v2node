package dispatcher

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

type dispatcherVariant string

const (
	currentDispatcher dispatcherVariant = "current"
	wrappedDispatcher dispatcherVariant = "wrapped"
)

func compareDispatchers(t *testing.T, check func(*testing.T, dispatcherVariant)) {
	for _, v := range []dispatcherVariant{currentDispatcher, wrappedDispatcher} {
		t.Run(string(v), func(t *testing.T) { check(t, v) })
	}
}

// 模拟用户统计全部启用。stats Manager 留空可直接暴露意外的重复注册。
type enabledStats struct{ policy.Manager }

func (enabledStats) ForLevel(uint32) policy.Session {
	return policy.Session{Stats: policy.Stats{UserUplink: true, UserDownlink: true, UserOnline: true}}
}

func (v dispatcherVariant) make(t testing.TB, d *DefaultDispatcher) routing.Dispatcher {
	t.Helper()
	if v == currentDispatcher {
		return d
	}
	d.policy = enabledStats{}
	p, err := newNativePrototype(d)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestNativeSniffReplay(t *testing.T) {
	compareDispatchers(t, func(t *testing.T, v dispatcherVariant) {
		for _, path := range []string{"Dispatch", "DispatchLink"} {
			t.Run(path, func(t *testing.T) {
				var logs accessCapture
				withDispatchLog(t, &logs)
				const request = "GET / HTTP/1.1\r\nHost: test.example\r\n\r\n"
				dest := net.TCPDestination(net.LocalHostIP, 80)
				email := format.RegistrationEmail("a|one", 1)
				in := &session.Inbound{Tag: "a", Source: dest, User: &protocol.MemoryUser{Email: email}}
				msg := &log.AccessMessage{Email: email}
				ctx := context.WithValue(t.Context(), core.XrayKey(1), new(core.Instance))
				ctx = session.ContextWithInbound(ctx, in)
				ctx = log.ContextWithAccessMessage(ctx, msg)
				ctx = session.ContextWithContent(ctx, &session.Content{SniffingRequest: session.SniffingRequest{
					Enabled: true, OverrideDestinationForProtocol: []string{"http"}, RouteOnly: true,
				}})
				done := make(chan struct{})
				d := testLinks(t, func(ctx context.Context, l *transport.Link) {
					defer close(done)
					ob := session.OutboundsFromContext(ctx)[0]
					if ob.Target != dest || ob.RouteTarget.Address == nil || ob.RouteTarget.Address.String() != "test.example" || session.ContentFromContext(ctx).Protocol != "http1" {
						t.Errorf("sniff target=%v route=%v", ob.Target, ob.RouteTarget)
					}
					if session.InboundFromContext(ctx).User.Email != email {
						t.Error("outbound lost generation")
					}
					mb, err := l.Reader.ReadMultiBuffer()
					defer buf.ReleaseMulti(mb)
					if err != nil || mb.String() != request {
						t.Errorf("replay %q: %v", mb.String(), err)
					}
					if err := l.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("ok"))}); err != nil {
						t.Error(err)
					}
				})
				d.router = testRouter{t: t}
				dispatch := v.make(t, d)
				if path == "Dispatch" {
					l, err := dispatch.Dispatch(ctx, dest)
					if err != nil {
						t.Fatal(err)
					}
					if err := l.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte(request))}); err != nil {
						t.Fatal(err)
					}
					awaitSignal(t, done)
				} else {
					l := &transport.Link{Reader: buf.NewReader(bytes.NewBufferString(request)), Writer: buf.Discard}
					if err := dispatch.DispatchLink(ctx, dest, l); err != nil {
						t.Fatal(err)
					}
					awaitSignal(t, done)
				}
				if len(logs.entries) != 1 || logs.entries[0].Email != "a|one" || logs.entries[0].Detour != "a >> test" {
					t.Fatalf("access entries: %+v", logs.entries)
				}
				if in.User.Email != email || msg.Email != email || msg.Detour != "" {
					t.Fatal("mutated source identity or log")
				}
				c := &d.Node("a").Traffic
				if c.GetUpCount("a|one") != int64(len(request)) || c.GetDownCount("a|one") != 2 {
					t.Fatal("replay accounting mismatch")
				}
			})
		}
	})
}

type accessCapture struct {
	entries []log.AccessMessage
}

func (c *accessCapture) Handle(m log.Message) {
	if msg, ok := m.(*log.AccessMessage); ok {
		c.entries = append(c.entries, *msg)
	}
}

// Xray 默认输出会启动异步日志协程，不能在 synctest 的虚拟时钟内等待外部队列。
// 本包没有并行测试，结束时恢复 Xray 默认的标准输出处理器。
func withDispatchLog(t testing.TB, h log.Handler) {
	log.RegisterHandler(h)
	t.Cleanup(func() { log.RegisterHandler(log.NewLogger(log.CreateStdoutLogWriter())) })
}

type discardDispatchLog struct{}

func (discardDispatchLog) Handle(log.Message) {}

func BenchmarkDispatchLinkAdapter(b *testing.B) {
	// 两组均构造路由与访问日志，排除控制台写入。包内没有并行基准。
	withDispatchLog(b, discardDispatchLog{})

	for _, v := range []dispatcherVariant{currentDispatcher, wrappedDispatcher} {
		b.Run(string(v), func(b *testing.B) {
			d := &DefaultDispatcher{ohm: testOutbounds{}, router: routing.DefaultRouter{}}
			defer d.Close()
			registerTestUser(b, d.EnsureNode("a", "tuic", 1), panel.UserInfo{Id: 7, Uuid: "one"}, 1)
			dispatch := v.make(b, d)
			dest := net.TCPDestination(net.LocalHostIP, 443)
			ctx := session.ContextWithInbound(b.Context(), &session.Inbound{Tag: "a", Source: dest, User: &protocol.MemoryUser{Email: format.RegistrationEmail("a|one", 1)}})
			ctx = log.ContextWithAccessMessage(ctx, &log.AccessMessage{Email: session.InboundFromContext(ctx).User.Email})
			src := buf.NewReader(bytes.NewReader(nil))
			b.ReportAllocs()
			for b.Loop() {
				err := dispatch.DispatchLink(ctx, dest, &transport.Link{Reader: src, Writer: buf.Discard})
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type countRoutes struct {
	routing.DefaultRouter
	calls int
}

func (r *countRoutes) PickRoute(ctx routing.Context) (routing.Route, error) {
	r.calls++
	return r.DefaultRouter.PickRoute(ctx)
}

// 嗅探读取直到注销回调中断才返回，确保取消发生在准入之后、选路之前。
type sniffWaiter struct {
	started chan struct{}
	stopped chan struct{}
	once    sync.Once
}

func (w *sniffWaiter) ReadMultiBuffer() (buf.MultiBuffer, error) {
	close(w.started)
	<-w.stopped
	return nil, io.EOF
}

func (w *sniffWaiter) Interrupt() { w.once.Do(func() { close(w.stopped) }) }

func TestNativeRevokeDuringSniff(t *testing.T) {
	compareDispatchers(t, func(t *testing.T, v dispatcherVariant) {
		var logs accessCapture
		withDispatchLog(t, &logs)
		synctest.Test(t, func(t *testing.T) {
			defer time.Sleep(time.Second) // 等待 Xray 超时读取的计时协程退出。
			reader := &sniffWaiter{started: make(chan struct{}), stopped: make(chan struct{})}
			called := false
			d := testLinks(t, func(ctx context.Context, _ *transport.Link) {
				called = true
				if ctx.Err() != context.Canceled {
					t.Error("lost cancellation")
				}
			})
			routes := new(countRoutes)
			d.router = routes
			dest := net.TCPDestination(net.LocalHostIP, 80)
			ctx := context.WithValue(t.Context(), core.XrayKey(1), new(core.Instance))
			ctx = session.ContextWithInbound(ctx, &session.Inbound{Tag: "a", Source: dest, User: &protocol.MemoryUser{Email: format.RegistrationEmail("a|one", 1)}})
			ctx = log.ContextWithAccessMessage(ctx, &log.AccessMessage{Email: session.InboundFromContext(ctx).User.Email})
			ctx = session.ContextWithContent(ctx, &session.Content{SniffingRequest: session.SniffingRequest{Enabled: true}})
			dispatch := v.make(t, d)
			done := make(chan error, 1)
			go func() { done <- dispatch.DispatchLink(ctx, dest, &transport.Link{Reader: reader, Writer: buf.Discard}) }()
			<-reader.started
			d.Node("a").UnregisterUser("a|one")
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			t.Logf("注销后选路 %d 次，访问日志 %d 条，出站处理调用 %t", routes.calls, len(logs.entries), called)
			if v == currentDispatcher && (routes.calls != 0 || len(logs.entries) != 0) {
				t.Error("current dispatcher routed after cancellation")
			}
			if called {
				t.Error("outbound invoked after revoke during sniff")
			}
		})
	})
}
