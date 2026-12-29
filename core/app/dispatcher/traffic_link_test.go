package dispatcher

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/limiter"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/routing"
	routing_session "github.com/xtls/xray-core/features/routing/session"
	hyaccount "github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/transport"
)

type testOutbounds struct{ outbound.Manager }

func (testOutbounds) GetDefaultHandler() outbound.Handler { return testOutbound{} }

type testOutbound struct{ outbound.Handler }

func (testOutbound) Tag() string                               { return "test" }
func (testOutbound) Dispatch(context.Context, *transport.Link) {}

type testRouter struct {
	routing.DefaultRouter
	t *testing.T
}

func (r testRouter) PickRoute(ctx routing.Context) (routing.Route, error) {
	if _, ok := ctx.(*routing_session.Context); !ok {
		r.t.Error("lost Xray session metadata")
	}
	if ctx.GetUser() != "a|one" {
		r.t.Errorf("registration leaked into route: %q", ctx.GetUser())
	}
	return r.DefaultRouter.PickRoute(ctx)
}

func TestBothDispatchPaths(t *testing.T) {
	limiter.Init()
	limit := limiter.AddLimiter("hysteria2", "a", []panel.UserInfo{{Id: 7, Uuid: "one"}}, nil)
	d := &DefaultDispatcher{ohm: testOutbounds{}, router: testRouter{t: t}}
	const key = "a|one"
	registered := &protocol.MemoryUser{Email: format.RegistrationEmail(key, 1), Account: &hyaccount.MemoryAccount{Auth: "11111111-1111-0000-8111-111111111111"}}
	validator := hyaccount.NewValidator()
	if err := validator.Add(registered); err != nil {
		t.Fatal(err)
	}
	d.RegisterUser(registered.Email)
	user := validator.Get("11111111-1111-0001-8111-111111111111")
	if user == nil || user == registered || user.Email != registered.Email {
		t.Fatal("expected a derived Hysteria2 user")
	}
	dest := net.UDPDestination(net.LocalHostIP, 1234)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 64 {
		wg.Go(func() {
			ctx := session.ContextWithInbound(t.Context(), &session.Inbound{User: user, Tag: "a", Source: dest})
			<-start
			if i%2 == 0 {
				in, out, _, err := d.getLink(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				if err := in.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("up"))}); err != nil {
					t.Error(err)
				}
				mb, err := out.Reader.ReadMultiBuffer()
				if err != nil {
					t.Error(err)
				}
				buf.ReleaseMulti(mb)
				return
			}
			link := &transport.Link{Reader: buf.NewReader(bytes.NewReader([]byte("abc"))), Writer: buf.NewWriter(io.Discard)}
			if err := d.DispatchLink(ctx, dest, link); err != nil {
				t.Error(err)
				return
			}
			mb, err := link.Reader.ReadMultiBuffer()
			if err != nil {
				t.Error(err)
			}
			buf.ReleaseMulti(mb)
			if err := link.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("down"))}); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	if user.Email != registered.Email {
		t.Fatal("routing changed the original session user")
	}
	c := d.trafficCounter("a")
	if c.GetUpCount(key) != 160 || c.GetDownCount(key) != 128 {
		t.Fatalf("up=%d down=%d", c.GetUpCount(key), c.GetDownCount(key))
	}
	if err := validator.DelByEmail(registered.Email); err != nil {
		t.Fatal(err)
	}
	d.UnregisterUser(key)
	c.Retire(key, 7)
	limit.GetOnlineDevice()
	d.RegisterUser(format.RegistrationEmail(key, 2))
	in := &session.Inbound{User: user, Tag: "a", Source: dest}
	if s, err := d.trackLink(in); err == nil || s != nil || c.Len() != 0 {
		t.Fatal("stale connection acquired new user's counter")
	}
	if online, _ := limit.GetOnlineDevice(); len(*online) != 0 {
		t.Fatal("stale connection consumed device quota")
	}
}
