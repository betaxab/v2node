package dispatcher

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/limiter"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	hyaccount "github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/transport"
)

type testOutbounds struct{ outbound.Manager }

func (testOutbounds) GetDefaultHandler() outbound.Handler { return testOutbound{} }

type testOutbound struct{ outbound.Handler }

func (testOutbound) Tag() string                               { return "test" }
func (testOutbound) Dispatch(context.Context, *transport.Link) {}

func TestBothDispatchPaths(t *testing.T) {
	limiter.Init()
	limiter.AddLimiter("hysteria2", "a", []panel.UserInfo{{Id: 7, Uuid: "one"}}, nil)
	d := &DefaultDispatcher{ohm: testOutbounds{}}
	user := &protocol.MemoryUser{Email: "a|one", Account: &hyaccount.MemoryAccount{Ctx: t.Context()}}
	d.RegisterUser(user)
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
	c := d.trafficCounter("a")
	if c.GetUpCount(user.Email) != 160 || c.GetDownCount(user.Email) != 128 {
		t.Fatalf("up=%d down=%d", c.GetUpCount(user.Email), c.GetDownCount(user.Email))
	}
	variant := &protocol.MemoryUser{Email: user.Email, Account: &hyaccount.MemoryAccount{Ctx: t.Context()}}
	if _, s := d.trackLink("a", variant, nil, nil); s == nil {
		t.Fatal("port variant rejected")
	}
	d.UnregisterUser(user.Email)
	c.Retire(user.Email, 7)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d.RegisterUser(&protocol.MemoryUser{Email: user.Email, Account: &hyaccount.MemoryAccount{Ctx: ctx}})
	if _, s := d.trackLink("a", user, nil, nil); s != nil || c.Len() != 0 {
		t.Fatal("stale connection acquired new user's counter")
	}
}
