package dispatcher

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/wyx2685/v2node/common/counter"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/transport"
)

// 模拟最后一次读取同时交付数据和错误，后续读取不能再次访问底层。
type finalRead struct {
	data  string
	err   error
	reads int
}

func (r *finalRead) Read(p []byte) (int, error) {
	r.reads++
	if r.reads > 1 {
		return 0, io.ErrClosedPipe
	}
	return copy(p, r.data), r.err
}

func TestUploadFinalRead(t *testing.T) {
	for _, tc := range []struct {
		name  string
		timed bool
		end   error
	}{
		{"normal", false, io.EOF}, {"timeout", true, io.EOF},
		{"normal-error", false, io.ErrUnexpectedEOF}, {"timeout-error", true, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := &finalRead{data: "last", err: tc.end}
			count := new(counter.Direction)
			r := &CounterReader{Reader: &buf.TimeoutWrapperReader{Reader: &buf.SingleReader{Reader: raw}}, Counter: count}
			var mb buf.MultiBuffer
			var err error
			if tc.timed {
				mb, err = r.ReadMultiBufferTimeout(100 * time.Millisecond)
			} else {
				mb, err = r.ReadMultiBuffer()
			}
			defer buf.ReleaseMulti(mb)
			if mb.String() != raw.data || count.Load() != 4 {
				t.Fatalf("payload=%q counted=%d err=%v", mb.String(), count.Load(), err)
			}
			if tc.timed {
				// Xray CopyOnceTimeout 对带错误的结果不执行写入。
				if err != nil {
					t.Fatalf("error before payload: %v", err)
				}
				var tail buf.MultiBuffer
				tail, err = r.ReadMultiBuffer()
				defer buf.ReleaseMulti(tail)
				if !tail.IsEmpty() {
					t.Fatal("duplicate payload")
				}
			}
			if err != tc.end || raw.reads != 1 || count.Load() != 4 {
				t.Fatalf("end=%v reads=%d counted=%d", err, raw.reads, count.Load())
			}
		})
	}
}

func uploadSniffContext(ctx context.Context, dest net.Destination) context.Context {
	ctx = context.WithValue(ctx, core.XrayKey(1), new(core.Instance))
	ctx = session.ContextWithInbound(ctx, &session.Inbound{Tag: "a", Source: dest, User: &protocol.MemoryUser{Email: "a|one|reg:1"}})
	return session.ContextWithContent(ctx, &session.Content{SniffingRequest: session.SniffingRequest{Enabled: true}})
}

func TestSniffFinalRead(t *testing.T) {
	for _, tc := range []struct{ name, data, protocol string }{
		{"complete", "GET / HTTP/1.1\r\nHost: test.example\r\n\r\n", "http1"},
		{"incomplete", "G", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := &finalRead{data: tc.data, err: io.EOF}
			dest := net.TCPDestination(net.LocalHostIP, 80)
			called := false
			d := testLinks(t, func(ctx context.Context, l *transport.Link) {
				called = true
				if got := session.ContentFromContext(ctx).Protocol; got != tc.protocol {
					t.Errorf("protocol=%q", got)
				}
				var dst buf.MultiBufferContainer
				defer dst.Close()
				if err := buf.CopyOnceTimeout(l.Reader, &dst, 100*time.Millisecond); err != nil {
					t.Errorf("replay: %v", err)
				}
				if dst.MultiBuffer.String() != tc.data {
					t.Errorf("payload=%q", dst.MultiBuffer.String())
				}
				mb, err := l.Reader.ReadMultiBuffer()
				defer buf.ReleaseMulti(mb)
				if !mb.IsEmpty() || err != io.EOF {
					t.Errorf("tail=%q err=%v", mb.String(), err)
				}
			})
			link := &transport.Link{Reader: &buf.SingleReader{Reader: raw}, Writer: buf.Discard}
			if err := d.DispatchLink(uploadSniffContext(t.Context(), dest), dest, link); err != nil {
				t.Fatal(err)
			}
			got := d.Node("a").Traffic.GetUpCount("a|one")
			if !called || got != int64(len(tc.data)) || raw.reads != 1 {
				t.Fatalf("called=%t counted=%d reads=%d", called, got, raw.reads)
			}
		})
	}
}

type delayedUpload struct {
	reads int
	first time.Duration
}

func (r *delayedUpload) ReadMultiBuffer() (buf.MultiBuffer, error) {
	r.reads++
	switch r.reads {
	case 1:
		time.Sleep(r.first)
		return buf.MergeBytes(nil, []byte("G")), nil
	case 2:
		time.Sleep(200 * time.Millisecond)
		return buf.MergeBytes(nil, []byte("ET")), io.EOF
	default:
		return nil, io.ErrClosedPipe
	}
}

func TestSniffRemainingBudgetAndLateData(t *testing.T) {
	for _, first := range []time.Duration{75 * time.Millisecond, 250 * time.Millisecond} {
		t.Run(first.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				raw := &delayedUpload{first: first}
				dest := net.TCPDestination(net.LocalHostIP, 80)
				start := time.Now()
				d := testLinks(t, func(_ context.Context, l *transport.Link) {
					if got := time.Since(start); got != 200*time.Millisecond {
						t.Errorf("sniff time=%v", got)
					}
					var dst buf.MultiBufferContainer
					defer dst.Close()
					if err := buf.Copy(l.Reader, &dst); err != nil {
						t.Errorf("copy: %v", err)
					}
					if got := dst.MultiBuffer.String(); got != "GET" {
						t.Errorf("payload=%q", got)
					}
				})
				if err := d.DispatchLink(uploadSniffContext(t.Context(), dest), dest, &transport.Link{Reader: raw, Writer: buf.Discard}); err != nil {
					t.Fatal(err)
				}
				if got := d.Node("a").Traffic.GetUpCount("a|one"); got != 3 || raw.reads != 2 {
					t.Fatalf("counted=%d reads=%d", got, raw.reads)
				}
			})
		})
	}
}

func TestSniffEarlierDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dest := net.TCPDestination(net.LocalHostIP, 80)
		ctx, cancel := context.WithTimeout(uploadSniffContext(t.Context(), dest), 50*time.Millisecond)
		defer cancel()
		raw := &delayedUpload{first: 75 * time.Millisecond}
		r := &cachedReader{reader: &buf.TimeoutWrapperReader{Reader: raw}}
		start := time.Now()
		_, err := sniffer(ctx, r, false, net.Network_TCP)
		if elapsed := time.Since(start); elapsed != 50*time.Millisecond || err != buf.ErrReadTimeout {
			t.Errorf("elapsed=%v err=%v", elapsed, err)
		}
		mb, err := r.ReadMultiBuffer()
		defer buf.ReleaseMulti(mb)
		if err != nil || mb.String() != "G" || raw.reads != 1 {
			t.Fatalf("late data=%q err=%v reads=%d", mb.String(), err, raw.reads)
		}
	})
}

func TestSniffCacheFinalError(t *testing.T) {
	raw := &finalRead{data: "last", err: io.ErrUnexpectedEOF}
	r := &cachedReader{reader: &buf.TimeoutWrapperReader{Reader: &buf.SingleReader{Reader: raw}}}
	payload := buf.New()
	defer payload.Release()
	if err := r.Cache(payload, time.Second); err != nil || payload.String() != "last" {
		t.Fatalf("cache=%q err=%v", payload.String(), err)
	}
	mb, err := r.ReadMultiBuffer()
	defer buf.ReleaseMulti(mb)
	if err != nil || mb.String() != "last" {
		t.Fatalf("replay=%q err=%v", mb.String(), err)
	}
	tail, err := r.ReadMultiBufferTimeout(time.Second)
	defer buf.ReleaseMulti(tail)
	if err != io.ErrUnexpectedEOF || !tail.IsEmpty() || raw.reads != 1 {
		t.Fatalf("tail=%q err=%v reads=%d", tail.String(), err, raw.reads)
	}
}
