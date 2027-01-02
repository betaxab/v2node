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
	"github.com/wyx2685/v2node/common/rate"
	xdispatcher "github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common"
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
	compareDispatchers(t, checkBothDispatchPaths)
}

func checkBothDispatchPaths(t *testing.T, variant dispatcherVariant) {
	d := &DefaultDispatcher{ohm: testOutbounds{}, router: testRouter{t: t}}
	const key = "a|one"
	registered := &protocol.MemoryUser{Email: format.RegistrationEmail(key, 1), Account: &hyaccount.MemoryAccount{Auth: "11111111-1111-0000-8111-111111111111"}}
	validator := hyaccount.NewValidator()
	if err := validator.Add(registered); err != nil {
		t.Fatal(err)
	}
	limit := d.EnsureNode("a", "hysteria2", 1)
	info := panel.UserInfo{Id: 7, Uuid: "one"}
	registerTestUser(t, limit, info, 1)
	user := validator.Get("11111111-1111-0001-8111-111111111111")
	if user == nil || user == registered || user.Email != registered.Email {
		t.Fatal("expected a derived Hysteria2 user")
	}
	dispatch := variant.make(t, d)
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
			if err := dispatch.DispatchLink(ctx, dest, link); err != nil {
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
	c := &limit.Traffic
	if c.GetUpCount(key) != 160 || c.GetDownCount(key) != 128 {
		t.Fatalf("up=%d down=%d", c.GetUpCount(key), c.GetDownCount(key))
	}
	if err := validator.DelByEmail(registered.Email); err != nil {
		t.Fatal(err)
	}
	limit.UnregisterUser(key)
	limit.GetOnlineDevice()
	registerTestUser(t, limit, info, 2)
	in := &session.Inbound{User: user, Tag: "a", Source: dest}
	if s, err := d.trackLink(in); err == nil || s != nil || c.Len() != 0 {
		t.Fatal("stale connection acquired new user's counter")
	}
	if online, _ := limit.GetOnlineDevice(); len(*online) != 0 {
		t.Fatal("stale connection consumed device quota")
	}
}

func TestUnlimitedLinksKeepSplice(t *testing.T) {
	compareDispatchers(t, checkUnlimitedLinksKeepSplice)
}

func checkUnlimitedLinksKeepSplice(t *testing.T, variant dispatcherVariant) {
	d := testLinks(t, nil)
	node := d.Node("a")
	dest := net.TCPDestination(net.LocalHostIP, 443)
	in := &session.Inbound{Tag: "a", User: &protocol.MemoryUser{Email: format.RegistrationEmail("a|two", 2)}, Source: dest}
	ctx := session.ContextWithInbound(t.Context(), in)
	check := func(w buf.Writer, splice int) {
		t.Helper()
		if in.CanSpliceCopy != splice {
			t.Fatalf("splice changed from %d to %d", splice, in.CanSpliceCopy)
		}
		if _, ok := w.(*xdispatcher.SizeStatWriter).Writer.(*rate.Writer); ok {
			t.Fatal("unlimited connection has a rate writer")
		}
	}
	// 覆盖首次不限速，以及曾经限速但当前已解除的用户。
	for _, splice := range []int{2, 1} {
		in.CanSpliceCopy = splice
		up, down, binding, err := d.getLink(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer common.Interrupt(up.Reader)
		defer common.Interrupt(down.Reader)
		if binding.Bucket != nil {
			t.Fatal("unlimited admission returned a bucket")
		}
		check(up.Writer, splice)
		check(down.Writer, splice)
		d.ohm = linkOutbounds{handle: func(_ context.Context, link *transport.Link) {
			node.UpdateLimits("a", []panel.UserInfo{{Id: 8, Uuid: "two", SpeedLimit: 1}})
			check(link.Writer, splice)
			check(up.Writer, splice)
			check(down.Writer, splice)
		}}
		link := &transport.Link{Reader: buf.NewReader(bytes.NewReader(nil)), Writer: buf.NewWriter(io.Discard)}
		if err := variant.make(t, d).DispatchLink(ctx, dest, link); err != nil {
			t.Fatal(err)
		}
		if binding.Registration.Err() != nil {
			t.Fatal("enabling a limit interrupted the original connection")
		}
		fresh, err := d.trackLink(in)
		if err != nil || fresh.Bucket == nil || fresh.Bucket.Get().Capacity() != 125000 {
			t.Fatal("new connection missed updated limit")
		}
		node.UpdateLimits("a", []panel.UserInfo{{Id: 8, Uuid: "two"}})
		if fresh.Bucket.Get() != nil {
			t.Fatal("existing rate writer retained a disabled limit")
		}
	}
}

func TestChangeLimitOnEstablishedLinks(t *testing.T) {
	compareDispatchers(t, checkChangeLimitOnEstablishedLinks)
}

func checkChangeLimitOnEstablishedLinks(t *testing.T, variant dispatcherVariant) {
	synctest.Test(t, func(t *testing.T) {
		d := testLinks(t, nil)
		node := d.Node("a")
		dest := net.TCPDestination(net.LocalHostIP, 443)
		in := &session.Inbound{Tag: "a", User: &protocol.MemoryUser{Email: format.RegistrationEmail("a|one", 1)}, Source: dest, CanSpliceCopy: 2}
		ctx := session.ContextWithInbound(t.Context(), in)
		up, down, binding, err := d.getLink(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer common.Interrupt(up.Reader)
		defer common.Interrupt(down.Reader)
		if in.CanSpliceCopy != 3 {
			t.Fatal("getLink allowed splice on a limited connection")
		}
		in.CanSpliceCopy = 2
		d.ohm = linkOutbounds{handle: func(_ context.Context, link *transport.Link) {
			node.UpdateLimits("a", []panel.UserInfo{{Id: 7, Uuid: "one", SpeedLimit: 2}})
			if binding.Bucket == nil || binding.Bucket.Get().Capacity() != 250000 || in.CanSpliceCopy != 3 {
				t.Fatal("existing connection missed new rate")
			}
			binding.Bucket.Get().Take(250000)
			start := time.Now()
			mb, err := link.Reader.ReadMultiBuffer()
			if err != nil || mb.Len() != 1250 || time.Since(start) != 0 {
				t.Fatal("DispatchLink upload was limited")
			}
			buf.ReleaseMulti(mb)
			for _, w := range []buf.Writer{up.Writer, down.Writer, link.Writer} {
				start = time.Now()
				if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(make([]byte, 1250))}); err != nil || time.Since(start) != 5*time.Millisecond {
					t.Fatalf("write delay=%v err=%v", time.Since(start), err)
				}
			}
		}}
		link := &transport.Link{Reader: buf.NewReader(bytes.NewReader(make([]byte, 1250))), Writer: buf.NewWriter(io.Discard)}
		if err := variant.make(t, d).DispatchLink(ctx, dest, link); err != nil {
			t.Fatal(err)
		}
		if node.Traffic.GetUpCount("a|one") != 2500 || node.Traffic.GetDownCount("a|one") != 2500 {
			t.Fatal("incorrect accounting after changing limits")
		}
	})
}
