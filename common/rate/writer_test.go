package rate

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
)

func TestCancelDuringRateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var dst bytes.Buffer
		w := NewRateLimitWriter(ctx, buf.NewWriter(&dst), NewDynamicBucket(1))
		start := time.Now()
		result := make(chan error, 1)
		go func() { result <- w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("slow"))}) }()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("write did not wait: %v", err)
		default:
		}
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) || dst.Len() != 0 || time.Since(start) != 0 {
			t.Fatalf("write returned %v after %s, wrote %d bytes", err, time.Since(start), dst.Len())
		}
	})
}

func TestMillisecondRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, speed := range []int64{125000, 1250000} {
			b := NewDynamicBucket(speed).Get()
			if d := b.Take(speed); d != 0 {
				t.Fatalf("initial burst delayed by %v", d)
			}
			for range 1000 {
				d := b.Take(speed / 1000)
				if d != time.Millisecond {
					t.Fatalf("rate %d B/s, expected 1ms, got %v", speed, d)
				}
				time.Sleep(d)
			}
			if d := b.Take(1); d != time.Millisecond {
				t.Fatalf("unexpected spare budget after one second: %v", d)
			}
		}
	})
}

func TestWaitingWritersFollowRateChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewDynamicBucket(125000)
		b.Get().Take(125000)
		var dst bytes.Buffer
		w := NewRateLimitWriter(t.Context(), buf.NewWriter(&dst), b)
		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(make([]byte, 1250))}) }()
		synctest.Wait()
		b.Update(125000)
		synctest.Wait()
		if dst.Len() != 0 {
			t.Fatal("same rate refilled bucket")
		}
		b.Update(0)
		if err := <-done; err != nil || time.Since(start) != 0 || dst.Len() != 1250 {
			t.Fatalf("disable: delay=%v, bytes=%d, err=%v", time.Since(start), dst.Len(), err)
		}
		b.Update(125000)
		b.Get().Take(125000)
		start = time.Now()
		go func() { done <- w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(make([]byte, 1250))}) }()
		synctest.Wait()
		b.Update(250000)
		if err := <-done; err != nil || time.Since(start) != 0 || dst.Len() != 2500 || b.Get().Available() != 248750 {
			t.Fatalf("change: delay=%v, bytes=%d, remaining=%d, err=%v", time.Since(start), dst.Len(), b.Get().Available(), err)
		}
	})
}

func TestDisableWakesAllWriters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewDynamicBucket(125000)
		b.Get().Take(125000)
		const streams = 64
		done := make(chan error, streams)
		start := time.Now()
		for range streams {
			go func() {
				w := NewRateLimitWriter(t.Context(), buf.NewWriter(io.Discard), b)
				done <- w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(make([]byte, 1250))})
			}()
		}
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("writers did not block")
		}
		b.Update(0)
		for range streams {
			if err := <-done; err != nil || time.Since(start) != 0 {
				t.Fatalf("delay=%v err=%v", time.Since(start), err)
			}
		}
	})
}
