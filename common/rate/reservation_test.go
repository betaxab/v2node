package rate

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
)

// 仅测限速写入器，复用只读的合成负载，排除网络和缓冲区分配。
type discardBatch struct{}

func (discardBatch) WriteMultiBuffer(buf.MultiBuffer) error { return nil }

func testBatch(size int) buf.MultiBuffer {
	var mb buf.MultiBuffer
	for size > 0 {
		n := min(size, buf.Size)
		mb = append(mb, buf.FromBytes(make([]byte, n)))
		size -= n
	}
	return mb
}

func TestReservationQueue(t *testing.T) {
	for _, mbps := range []int{1, 10} {
		for _, size := range []int{16 << 10, 128 << 10} {
			for _, streams := range []int{1, 8, 64} {
				t.Run(fmt.Sprintf("%dMbps/%dKiB/%d", mbps, size>>10, streams), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						checkReservationQueue(t, mbps, size, streams)
					})
				})
			}
		}
	}
}

func checkReservationQueue(t *testing.T, mbps, size, streams int) {
	t.Helper()
	speed := int64(mbps * 125000)
	b := NewDynamicBucket(speed)
	b.Get().Take(speed)
	mb := testBatch(size)
	start := time.Now()
	finished := make(chan time.Duration, streams)
	for range streams {
		go func() {
			w := NewRateLimitWriter(t.Context(), discardBatch{}, b)
			if err := w.WriteMultiBuffer(mb); err != nil {
				t.Error(err)
			}
			finished <- time.Since(start)
		}()
	}
	synctest.Wait()
	w := NewRateLimitWriter(t.Context(), discardBatch{}, b)
	if err := w.WriteMultiBuffer(testBatch(1250)); err != nil {
		t.Fatal(err)
	}
	small := time.Since(start)
	first, last := time.Hour, time.Duration(0)
	for range streams {
		d := <-finished
		first = min(first, d)
		last = max(last, d)
	}
	// 全部流都已排队，小包只需等一个大批次的预留和自身的额度。
	tickBytes := int(speed / 1000)
	budget := func(bytes int) time.Duration {
		return time.Duration((bytes+tickBytes-1)/tickBytes) * time.Millisecond
	}
	if small > 50*time.Millisecond+budget(1250) {
		t.Fatalf("small write waited %v", small)
	}
	if first < budget(size) || first > budget(size+1250) || time.Since(start) != budget(size*streams+1250) {
		t.Fatalf("unexpected bulk progress or aggregate rate: first=%v last=%v total=%v", first, last, time.Since(start))
	}
	t.Logf("small=%v first=%v last=%v total=%v", small, first, last, time.Since(start))
}

func BenchmarkReservation(b *testing.B) {
	for _, size := range []int{1250, 16 << 10, 128 << 10} {
		b.Run(fmt.Sprintf("ready/%dB", size), func(b *testing.B) {
			w := NewRateLimitWriter(context.Background(), discardBatch{}, NewDynamicBucket(1_000_000_000_000_000))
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
		{"saturated/8", 10, 1, 8, 1, 128 << 10},
		{"saturated/64", 10, 1, 64, 1, 16 << 10},
		{"slow", 1, 512, 1, 1, 128 << 10},
		{"fast", 1000, 1, 64, 128, 16 << 10},
	} {
		b.Run(tc.name, func(b *testing.B) {
			speed := int64(tc.mbps) * 125000
			b.SetBytes(int64(tc.users * tc.streams * tc.writes * tc.size))
			b.ReportAllocs()
			mb := testBatch(tc.size)
			for b.Loop() {
				var wg sync.WaitGroup
				for range tc.users {
					bucket := NewDynamicBucket(speed)
					bucket.Get().Take(speed)
					for range tc.streams {
						wg.Go(func() {
							w := NewRateLimitWriter(b.Context(), discardBatch{}, bucket)
							for range tc.writes {
								if err := w.WriteMultiBuffer(mb); err != nil {
									b.Error(err)
								}
							}
						})
					}
				}
				wg.Wait()
			}
		})
	}
}

func TestBulkProgressWithContinuousSmallWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewDynamicBucket(125000)
		b.Get().Take(125000)
		w := NewRateLimitWriter(t.Context(), discardBatch{}, b)
		big, small := testBatch(128<<10), testBatch(1250)
		const streams = 4
		done := make(chan struct{}, streams)
		start := time.Now()
		for range streams {
			go func() {
				if err := w.WriteMultiBuffer(big); err != nil {
					t.Error(err)
				}
				done <- struct{}{}
			}()
		}
		synctest.Wait()
		for len(done) < streams {
			if err := w.WriteMultiBuffer(small); err != nil {
				t.Fatal(err)
			}
			if time.Since(start) > 10*time.Second {
				t.Fatal("bulk writes starved")
			}
		}
		t.Logf("all bulk writes completed in %v", time.Since(start))
	})
}

type batchRecorder struct {
	calls int
	mb    buf.MultiBuffer
}

func (r *batchRecorder) WriteMultiBuffer(mb buf.MultiBuffer) error {
	r.calls++
	r.mb = mb
	return nil
}

func TestQueuedBulkUpdate(t *testing.T) {
	for _, mode := range []string{"cancel", "disable", "change"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				b := NewDynamicBucket(125000)
				b.Get().Take(125000)
				const streams = 8
				var dst [streams]batchRecorder
				var data [streams]buf.MultiBuffer
				done := make(chan error, streams)
				for i := range streams {
					data[i] = testBatch(16 << 10)
					go func() {
						w := NewRateLimitWriter(ctx, &dst[i], b)
						done <- w.WriteMultiBuffer(data[i])
					}()
				}
				synctest.Wait()
				time.Sleep(20 * time.Millisecond)
				start := time.Now()
				switch mode {
				case "cancel":
					cancel()
				case "disable":
					b.Update(0)
				case "change":
					b.Update(250000)
				}
				for range streams {
					err := <-done
					if (mode == "cancel" && !errors.Is(err, context.Canceled)) || (mode != "cancel" && err != nil) {
						t.Fatal("unexpected result", err)
					}
				}
				if time.Since(start) != 0 {
					t.Fatal("waiters did not wake immediately")
				}
				for i := range streams {
					if mode == "cancel" {
						if dst[i].calls != 0 || data[i][0] != nil {
							t.Fatal("canceled batch forwarded or retained")
						}
					} else if dst[i].calls != 1 || dst[i].mb.Len() != 16<<10 || &dst[i].mb[0] != &data[i][0] {
						t.Fatal("batch split, copied or delivered more than once")
					}
				}
				if mode == "change" && b.Get().Available() != 250000-streams*(16<<10) {
					t.Fatal("new bucket charged incorrectly")
				}
			})
		})
	}
}
