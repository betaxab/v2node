package rate

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
	xrate "golang.org/x/time/rate"
)

// 仅用于对照。所有实现共享一个用户的注册上下文，写入边界和初始额度相同。
type algorithm string

const (
	current algorithm = "current"
	waitN   algorithm = "waitN"
	queued  algorithm = "queuedWaitN"
)

var algorithms = []algorithm{current, waitN, queued}

func (a algorithm) writer(ctx context.Context, dst buf.Writer, speed int64) (buf.Writer, func(int64)) {
	if a == current {
		b := NewDynamicBucket(speed)
		return NewRateLimitWriter(ctx, dst, b), b.Update
	}
	w := &trialWriter{ctx: ctx, dst: dst, queued: a == queued}
	w.update(speed)
	return w, w.update
}

type trialWriter struct {
	ctx    context.Context
	dst    buf.Writer
	queued bool
	state  atomic.Pointer[trialState]
}

type trialState struct {
	ctx    context.Context
	cancel context.CancelFunc
	lim    *xrate.Limiter
	burst  int
	bulk   atomic.Pointer[bulkQueue]
}

// 与生产实现一样，由用户锁串行更新。SetLimit 不会唤醒已经进入 WaitN 的写入。
func (w *trialWriter) update(speed int64) {
	if old := w.state.Load(); old != nil && int64(old.burst) == speed {
		return
	}
	var next *trialState
	if speed > 0 {
		ctx, cancel := context.WithCancel(w.ctx)
		next = &trialState{ctx: ctx, cancel: cancel, burst: int(speed),
			lim: xrate.NewLimiter(xrate.Limit(speed), int(speed))}
	}
	if old := w.state.Swap(next); old != nil {
		old.cancel()
	}
}

func (s *trialState) wait(n int, queue bool) error {
	step := s.burst
	if queue && n > smallBatch {
		q := s.bulk.Load()
		if (q == nil || len(q.turn) == 0) && s.lim.AllowN(time.Now(), n) {
			return nil
		}
		if q == nil {
			s.bulk.CompareAndSwap(nil, &bulkQueue{turn: make(chan struct{}, 1)})
			q = s.bulk.Load()
		}
		select {
		case q.turn <- struct{}{}:
			defer func() { <-q.turn }()
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
		step = max(1, s.burst/20)
	}
	for n > 0 {
		part := min(n, step)
		if err := s.lim.WaitN(s.ctx, part); err != nil {
			return err
		}
		n -= part
	}
	return nil
}

func (w *trialWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	for {
		state := w.state.Load()
		if state == nil {
			break
		}
		err := state.wait(int(mb.Len()), w.queued)
		if state != w.state.Load() && w.ctx.Err() == nil {
			continue
		}
		if err != nil {
			buf.ReleaseMulti(mb)
			return err
		}
		break
	}
	if err := w.ctx.Err(); err != nil {
		buf.ReleaseMulti(mb)
		return err
	}
	return w.dst.WriteMultiBuffer(mb)
}

func writeBatch(t testing.TB, w buf.Writer, mb buf.MultiBuffer) {
	t.Helper()
	if err := w.WriteMultiBuffer(mb); err != nil {
		t.Fatal(err)
	}
}

func TestLimiterComparison(t *testing.T) {
	for _, a := range algorithms {
		for _, mbps := range []int{1, 10} {
			t.Run(fmt.Sprintf("%s/%dMbps", a, mbps), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					speed := mbps * 125000
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					w, _ := a.writer(ctx, discardBatch{}, int64(speed))
					start := time.Now()
					writeBatch(t, w, testBatch(speed))
					if time.Since(start) != 0 {
						t.Fatal("initial one-second burst delayed")
					}
					writeBatch(t, w, testBatch(125))
					t.Logf("125 B after burst: %v", time.Since(start))
					refill := time.Second * 125 / time.Duration(speed)
					if a == current {
						refill = time.Millisecond
					}
					if got := time.Since(start); got != refill {
						t.Fatalf("first refill after %v, want %v", got, refill)
					}
					// 连续写入 60 秒额度，含超过一桶的批次。
					full := testBatch(128 << 10)
					remaining := 60*speed - 125
					for remaining >= 128<<10 {
						writeBatch(t, w, full)
						remaining -= 128 << 10
					}
					writeBatch(t, w, testBatch(remaining))
					checkDuration(t, time.Since(start), 60*time.Second)
				})
				for _, kib := range []int{16, 128} {
					t.Run(fmt.Sprintf("%dKiB", kib), func(t *testing.T) {
						synctest.Test(t, func(t *testing.T) {
							compareQueue(t, a, mbps*125000, kib<<10)
						})
					})
				}
			})
		}
	}
}

// 生产桶按毫秒补充，连续补充时允许每次转为 Duration 产生纳秒级舍入。
func checkDuration(t *testing.T, got, want time.Duration) {
	t.Helper()
	if got < want-time.Microsecond || got > want+time.Millisecond {
		t.Fatalf("duration %v, want %v within refill precision", got, want)
	}
}

func compareQueue(t *testing.T, a algorithm, speed, size int) {
	const streams = 64
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w, _ := a.writer(ctx, discardBatch{}, int64(speed))
	writeBatch(t, w, testBatch(speed))
	big := testBatch(size)
	start := time.Now()
	done := make(chan error, streams)
	for range streams {
		go func() { done <- w.WriteMultiBuffer(big) }()
	}
	synctest.Wait()
	writeBatch(t, w, testBatch(1250))
	small := time.Since(start)
	for range streams {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	total := time.Since(start)
	t.Logf("small=%v total=%v", small, total)
	checkDuration(t, total, time.Second*time.Duration(streams*size+1250)/time.Duration(speed))
	if a == waitN {
		checkDuration(t, small, time.Second*time.Duration(streams*min(speed, size)+1250)/time.Duration(speed))
	} else if small > 50*time.Millisecond+time.Second*1250/time.Duration(speed) {
		t.Fatalf("small write queued for %v", small)
	}
}

func TestLimiterComparisonUpdate(t *testing.T) {
	for _, a := range algorithms {
		for _, action := range []string{"cancel", "disable", "change"} {
			t.Run(string(a)+"/"+action, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					dst := new(batchRecorder)
					w, update := a.writer(ctx, dst, 125000)
					mb := testBatch(128 << 10)
					done := make(chan error, 1)
					go func() { done <- w.WriteMultiBuffer(mb) }()
					synctest.Wait()
					time.Sleep(time.Millisecond)
					update(125000)
					synctest.Wait()
					if len(done) != 0 || dst.calls != 0 {
						t.Fatal("same speed granted extra tokens or split the write")
					}
					start := time.Now()
					switch action {
					case "cancel":
						cancel()
					case "disable":
						update(0)
					case "change":
						update(250000)
					}
					err := <-done
					if time.Since(start) != 0 {
						t.Fatal("pending write did not wake immediately")
					}
					if action == "cancel" {
						if !errors.Is(err, context.Canceled) || dst.calls != 0 || mb[0] != nil {
							t.Fatal("canceled write retained or forwarded")
						}
						return
					}
					if err != nil || dst.calls != 1 || &dst.mb[0] != &mb[0] || dst.mb.Len() != 128<<10 {
						t.Fatal("batch was split, copied or not delivered exactly once", err)
					}
					if action == "change" {
						writeBatch(t, w, testBatch(250000-(128<<10)+2500))
						checkDuration(t, time.Since(start), 10*time.Millisecond)
					}
				})
			})
		}
	}
}

// 调低速率后，排队的各流应共享新桶的一份初始额度，并继续响应注销。
func TestLimiterComparisonQueuedChange(t *testing.T) {
	for _, a := range algorithms {
		t.Run(string(a), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				w, update := a.writer(ctx, discardBatch{}, 1250000)
				writeBatch(t, w, testBatch(1250000))
				const streams = 16
				done := make(chan error, streams)
				for range streams {
					mb := testBatch(16 << 10)
					go func() { done <- w.WriteMultiBuffer(mb) }()
				}
				synctest.Wait()
				update(125000)
				synctest.Wait()
				const released = 125000 / (16 << 10)
				if len(done) != released {
					t.Fatalf("expected %d immediate writes after slowdown, got %d", released, len(done))
				}
				for range released {
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				}
				start := time.Now()
				cancel()
				for range streams - released {
					if err := <-done; !errors.Is(err, context.Canceled) || time.Since(start) != 0 {
						t.Fatalf("queued cancellation: err=%v, elapsed=%v", err, time.Since(start))
					}
				}
			})
		})
	}
}

// 直接扣除初始令牌，避免为 1 Gbps 的桶分配 125 MB 预热数据。
func drainInitial(b *testing.B, w buf.Writer, speed int) {
	switch w := w.(type) {
	case *Writer:
		if w.limiter.Get().Take(int64(speed)) != 0 {
			b.Fatal("initial burst delayed")
		}
	case *trialWriter:
		if !w.state.Load().lim.AllowN(time.Now(), speed) {
			b.Fatal("initial burst rejected")
		}
	default:
		b.Fatal("unknown writer")
	}
}

func BenchmarkLimiterComparison(b *testing.B) {
	for _, a := range algorithms {
		b.Run(string(a), func(b *testing.B) {
			b.Run("setup", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					ctx, cancel := context.WithCancel(context.Background())
					a.writer(ctx, discardBatch{}, 125000)
					cancel()
				}
			})
			for _, size := range []int{1250, 16 << 10, 128 << 10} {
				b.Run(fmt.Sprintf("ready-%d", size), func(b *testing.B) {
					// 使用可容纳在 int 中的高带宽，确保循环不耗尽令牌。
					if strconv.IntSize < 64 {
						b.Skip("requires 64-bit int")
					}
					ctx, cancel := context.WithCancel(b.Context())
					defer cancel()
					w, _ := a.writer(ctx, discardBatch{}, 1e15)
					mb := testBatch(size)
					b.ReportAllocs()
					for b.Loop() {
						if err := w.WriteMultiBuffer(mb); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
			for _, tc := range []struct {
				name                               string
				mbps, users, streams, writes, size int
			}{
				{"slow", 1, 512, 1, 1, 128 << 10},
				{"shared", 10, 1, 64, 1, 16 << 10},
				{"fast", 1000, 1, 64, 128, 16 << 10},
			} {
				b.Run(tc.name, func(b *testing.B) {
					speed := tc.mbps * 125000
					payload := testBatch(tc.size)
					// 复用只读缓冲，预先耗尽初始额度，不将建桶和预热计入耗时。
					b.SetBytes(int64(tc.users * tc.streams * tc.writes * tc.size))
					b.ReportAllocs()
					for b.Loop() {
						b.StopTimer()
						writers := make([]buf.Writer, tc.users)
						cancels := make([]context.CancelFunc, tc.users)
						for i := range writers {
							ctx, cancel := context.WithCancel(b.Context())
							cancels[i] = cancel
							writers[i], _ = a.writer(ctx, discardBatch{}, int64(speed))
						}
						for _, w := range writers {
							drainInitial(b, w, speed)
						}
						b.StartTimer()
						var wg sync.WaitGroup
						for _, w := range writers {
							for range tc.streams {
								wg.Go(func() {
									for range tc.writes {
										if err := w.WriteMultiBuffer(payload); err != nil {
											b.Error(err)
											return
										}
									}
								})
							}
						}
						wg.Wait()
						b.StopTimer()
						for _, cancel := range cancels {
							cancel()
						}
						b.StartTimer()
					}
				})
			}
		})
	}
}
