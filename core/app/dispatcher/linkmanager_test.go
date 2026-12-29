package dispatcher

import (
	"context"
	"errors"
	"io"
	stdnet "net"
	"testing"
	"time"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/limiter"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/proxy/tuic"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type linkOutbounds struct {
	outbound.Manager
	handle func(context.Context, *transport.Link)
}

func (m linkOutbounds) GetDefaultHandler() outbound.Handler { return linkHandler{handle: m.handle} }

type linkHandler struct {
	testOutbound
	handle func(context.Context, *transport.Link)
}

func (h linkHandler) Dispatch(ctx context.Context, l *transport.Link) { h.handle(ctx, l) }

func testLinks(t *testing.T, handle func(context.Context, *transport.Link)) *DefaultDispatcher {
	t.Helper()
	limiter.Init()
	limiter.AddLimiter("test", "a", []panel.UserInfo{{Id: 7, Uuid: "one", SpeedLimit: 1}, {Id: 8, Uuid: "two"}}, nil)
	d := &DefaultDispatcher{ohm: linkOutbounds{handle: handle}}
	d.RegisterUser(format.RegistrationEmail("a|one", 1))
	d.RegisterUser(format.RegistrationEmail("a|two", 2))
	t.Cleanup(func() { d.Close() })
	return d
}

func awaitSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for stream")
	}
}

func TestDispatchCancelsBothPipes(t *testing.T) {
	started, finished := make(chan struct{}), make(chan struct{})
	d := testLinks(t, func(ctx context.Context, link *transport.Link) {
		defer close(finished)
		mb, err := link.Reader.ReadMultiBuffer()
		if err != nil || mb.Len() != 2 {
			t.Errorf("first read = %d, %v", mb.Len(), err)
		}
		buf.ReleaseMulti(mb)
		close(started)
		if _, err = link.Reader.ReadMultiBuffer(); err == nil {
			t.Error("uplink still readable")
		}
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Error("handler context not canceled")
		}
	})
	dest := net.TCPDestination(net.LocalHostIP, 443)
	in := &session.Inbound{Tag: "a", Source: dest, User: &protocol.MemoryUser{Email: format.RegistrationEmail("a|one", 1)}}
	l, err := d.Dispatch(session.ContextWithInbound(t.Context(), in), dest)
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("up"))}); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, started)
	d.UnregisterUser("a|one")
	awaitSignal(t, finished)
	if _, err := l.Reader.ReadMultiBuffer(); err == nil {
		t.Error("downlink still readable")
	}
	if got := d.trafficCounter("a").GetUpCount("a|one"); got != 2 {
		t.Fatalf("uploaded %d", got)
	}
}

// 让 Xray 的 TUIC 入站自己构造不带 Close 的 UDP 读写包装器。
// 第一个数据包用于建立调度，第二次读取阻塞在底层连接上。
type testPacketConn struct {
	stdnet.Conn
	user    *protocol.MemoryUser
	first   bool
	reading chan struct{}
}

func (c *testPacketConn) User() *protocol.MemoryUser { return c.user }
func (c *testPacketConn) ReadPacket() ([]byte, net.Destination, error) {
	if c.first {
		c.first = false
		return []byte("udp"), net.UDPDestination(net.LocalHostIP, 53), nil
	}
	close(c.reading)
	_, err := c.Read(make([]byte, 1))
	return nil, net.Destination{}, err
}
func (*testPacketConn) WritePacket([]byte, net.Destination) error { return nil }

func TestTUICBlockedUDPRead(t *testing.T) {
	a, b := stdnet.Pipe()
	defer b.Close()
	defer a.Close()
	packet := &testPacketConn{Conn: a, user: &protocol.MemoryUser{Email: format.RegistrationEmail("a|one", 1)}, first: true, reading: make(chan struct{})}
	conn := &stat.CounterConnection{Connection: packet}
	in := &session.Inbound{Tag: "a", Source: net.UDPDestination(net.LocalHostIP, 1234), Conn: conn}
	ctx := session.ContextWithInbound(t.Context(), in)
	d := testLinks(t, func(ctx context.Context, l *transport.Link) {
		mb, err := l.Reader.ReadMultiBuffer()
		if err != nil || mb.Len() != 3 {
			t.Errorf("first packet = %d, %v", mb.Len(), err)
		}
		buf.ReleaseMulti(mb)
		if _, err = l.Reader.ReadMultiBuffer(); err == nil || ctx.Err() != context.Canceled {
			t.Errorf("read=%v, ctx=%v", err, ctx.Err())
		}
	})
	server, err := tuic.NewServer(ctx, &tuic.ServerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Process(ctx, net.Network_TCP, conn, d); err != nil {
			t.Error(err)
		}
	}()
	awaitSignal(t, packet.reading)
	d.UnregisterUser("a|one")
	awaitSignal(t, done)
	if got := d.trafficCounter("a").GetUpCount("a|one"); got != 3 {
		t.Fatalf("uploaded %d", got)
	}
}

func TestRegistrationCancellationIsolation(t *testing.T) {
	d := testLinks(t, nil)
	bind := func(email string) *userLink {
		t.Helper()
		l, err := d.trackLink(&session.Inbound{Tag: "a", User: &protocol.MemoryUser{Email: email}, Source: net.TCPDestination(net.LocalHostIP, 1234)})
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	old := bind(format.RegistrationEmail("a|one", 1))
	if old.bucket == nil || old.storage == nil {
		t.Fatal("lost limiter or storage")
	}
	other := bind(format.RegistrationEmail("a|two", 2))
	completed := make(chan struct{})
	_, release := old.bind(t.Context(), func() { close(completed) })
	release()
	interrupted := make(chan struct{})
	ctx, release := old.bind(t.Context(), func() { close(interrupted) })
	defer release()
	d.RegisterUser(format.RegistrationEmail("a|one", 3))
	awaitSignal(t, interrupted)
	if ctx.Err() != context.Canceled || other.registration.Err() != nil {
		t.Fatal("incorrect cancellation scope")
	}
	select {
	case <-completed:
		t.Fatal("interrupted completed stream")
	default:
	}
	fresh := bind(format.RegistrationEmail("a|one", 3))
	if fresh.registration.Err() != nil {
		t.Fatal("new user inherited cancellation")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if fresh.registration.Err() == nil || other.registration.Err() == nil {
		t.Fatal("dispatcher retained active users")
	}
}

func TestDispatchLinkLeavesUnrelatedConnectionOpen(t *testing.T) {
	a, b := stdnet.Pipe()
	defer a.Close()
	defer b.Close()
	started, done := make(chan struct{}), make(chan struct{})
	d := testLinks(t, func(ctx context.Context, _ *transport.Link) { close(started); <-ctx.Done() })
	dest := net.TCPDestination(net.LocalHostIP, 443)
	conn := &testPacketConn{Conn: a, user: &protocol.MemoryUser{Email: format.RegistrationEmail("a|two", 2)}}
	in := &session.Inbound{Tag: "a", Source: dest, Conn: conn, User: &protocol.MemoryUser{Email: format.RegistrationEmail("a|one", 1)}}
	go func() {
		defer close(done)
		reader, writer := io.Pipe()
		defer reader.Close()
		defer writer.Close()
		err := d.DispatchLink(session.ContextWithInbound(t.Context(), in), dest, &transport.Link{Reader: buf.NewReader(reader), Writer: buf.NewWriter(writer)})
		if err != nil {
			t.Error(err)
		}
	}()
	awaitSignal(t, started)
	d.UnregisterUser("a|one")
	awaitSignal(t, done)
	if err := a.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("closed unrelated connection: %v", err)
	}
}
