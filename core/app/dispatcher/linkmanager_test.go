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
	d := &DefaultDispatcher{ohm: linkOutbounds{handle: handle}}
	node := d.EnsureNode("a", "test", 2)
	registerTestUser(t, node, panel.UserInfo{Id: 7, Uuid: "one", SpeedLimit: 1}, 1)
	registerTestUser(t, node, panel.UserInfo{Id: 8, Uuid: "two"}, 2)
	t.Cleanup(func() { d.Close() })
	return d
}

func registerTestUser(t testing.TB, node *limiter.Limiter, info panel.UserInfo, generation uint64) {
	t.Helper()
	if err := node.RegisterUser(format.RegistrationEmail(format.UserTag("a", info.Uuid), generation), info); err != nil {
		t.Fatal(err)
	}
}

func awaitSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for stream")
	}
}

func checkRetiredUpload(t *testing.T, node *limiter.Limiter, want int64) {
	t.Helper()
	if node.Traffic.Len() != 0 {
		t.Fatal("retired counter still active")
	}
	var got int64
	node.DrainTraffic(1000, func(uid int, up, down int64) {
		if uid != 7 || down != 0 {
			t.Fatalf("unexpected retired traffic uid=%d down=%d", uid, down)
		}
		got += up
	})
	if got != want {
		t.Fatalf("retired upload = %d, want %d", got, want)
	}
}

func TestDispatchCancelsBothPipes(t *testing.T) {
	compareDispatchers(t, checkDispatchCancelsBothPipes)
}

func checkDispatchCancelsBothPipes(t *testing.T, variant dispatcherVariant) {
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
	l, err := variant.make(t, d).Dispatch(session.ContextWithInbound(t.Context(), in), dest)
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("up"))}); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, started)
	d.Node("a").UnregisterUser("a|one")
	awaitSignal(t, finished)
	if _, err := l.Reader.ReadMultiBuffer(); err == nil {
		t.Error("downlink still readable")
	}
	checkRetiredUpload(t, d.Node("a"), 2)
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
	compareDispatchers(t, checkTUICBlockedUDPRead)
}

func checkTUICBlockedUDPRead(t *testing.T, variant dispatcherVariant) {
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
	dispatch := variant.make(t, d)
	go func() {
		defer close(done)
		if err := server.Process(ctx, net.Network_TCP, conn, dispatch); err != nil {
			t.Error(err)
		}
	}()
	awaitSignal(t, packet.reading)
	d.Node("a").UnregisterUser("a|one")
	awaitSignal(t, done)
	checkRetiredUpload(t, d.Node("a"), 3)
}

func TestRegistrationCancellationIsolation(t *testing.T) {
	d := testLinks(t, nil)
	bind := func(email string) *limiter.Admission {
		t.Helper()
		l, err := d.trackLink(&session.Inbound{Tag: "a", User: &protocol.MemoryUser{Email: email}, Source: net.TCPDestination(net.LocalHostIP, 1234)})
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	old := bind(format.RegistrationEmail("a|one", 1))
	if old.Bucket == nil || old.Storage == nil {
		t.Fatal("lost limiter or storage")
	}
	other := bind(format.RegistrationEmail("a|two", 2))
	completed := make(chan struct{})
	finished := bind(format.RegistrationEmail("a|one", 1))
	_, release := bindLink(finished, t.Context(), func() { close(completed) })
	release()
	interrupted := make(chan struct{})
	ctx, release := bindLink(old, t.Context(), func() { close(interrupted) })
	defer release()
	registerTestUser(t, d.Node("a"), panel.UserInfo{Id: 7, Uuid: "one", SpeedLimit: 1}, 3)
	awaitSignal(t, interrupted)
	if ctx.Err() != context.Canceled || other.Registration.Err() != nil {
		t.Fatal("incorrect cancellation scope")
	}
	select {
	case <-completed:
		t.Fatal("interrupted completed stream")
	default:
	}
	fresh := bind(format.RegistrationEmail("a|one", 3))
	if fresh.Registration.Err() != nil {
		t.Fatal("new user inherited cancellation")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if fresh.Registration.Err() == nil || other.Registration.Err() == nil {
		t.Fatal("dispatcher retained active users")
	}
}

func TestDispatchLinkLeavesUnrelatedConnectionOpen(t *testing.T) {
	compareDispatchers(t, checkDispatchLinkLeavesUnrelatedConnectionOpen)
}

func checkDispatchLinkLeavesUnrelatedConnectionOpen(t *testing.T, variant dispatcherVariant) {
	a, b := stdnet.Pipe()
	defer a.Close()
	defer b.Close()
	started, done := make(chan struct{}), make(chan struct{})
	d := testLinks(t, func(ctx context.Context, _ *transport.Link) { close(started); <-ctx.Done() })
	dest := net.TCPDestination(net.LocalHostIP, 443)
	conn := &testPacketConn{Conn: a, user: &protocol.MemoryUser{Email: format.RegistrationEmail("a|two", 2)}}
	in := &session.Inbound{Tag: "a", Source: dest, Conn: conn, User: &protocol.MemoryUser{Email: format.RegistrationEmail("a|one", 1)}}
	dispatch := variant.make(t, d)
	go func() {
		defer close(done)
		reader, writer := io.Pipe()
		defer reader.Close()
		defer writer.Close()
		err := dispatch.DispatchLink(session.ContextWithInbound(t.Context(), in), dest, &transport.Link{Reader: buf.NewReader(reader), Writer: buf.NewWriter(writer)})
		if err != nil {
			t.Error(err)
		}
	}()
	awaitSignal(t, started)
	d.Node("a").UnregisterUser("a|one")
	awaitSignal(t, done)
	if err := a.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("closed unrelated connection: %v", err)
	}
}

func TestNodeRemovedBetweenAdmissionAndBind(t *testing.T) {
	d := testLinks(t, nil)
	in := &session.Inbound{Tag: "a", Source: net.TCPDestination(net.LocalHostIP, 443), User: &protocol.MemoryUser{Email: format.RegistrationEmail("a|one", 1)}}
	old, err := d.trackLink(in)
	if err != nil {
		t.Fatal(err)
	}
	d.RemoveNode("a")
	if _, err := d.trackLink(in); err == nil || d.Node("a") != nil {
		t.Fatal("old session recreated removed node")
	}
	node := d.EnsureNode("a", "test", 1)
	registerTestUser(t, node, panel.UserInfo{Id: 7, Uuid: "one"}, 3)
	interrupted := make(chan struct{})
	ctx, release := bindLink(old, t.Context(), func() { close(interrupted) })
	defer release()
	if ctx.Err() != context.Canceled {
		t.Fatal("late bind missed cancellation")
	}
	awaitSignal(t, interrupted)
	if _, err := d.trackLink(in); err == nil || node.Traffic.Len() != 0 {
		t.Fatal("old generation acquired new node's counter")
	}
}
