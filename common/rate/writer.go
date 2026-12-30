package rate

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/juju/ratelimit"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
)

type Writer struct {
	registration context.Context
	writer       buf.Writer
	limiter      *DynamicBucket
}

// 令牌桶与变更通知一起发布，避免写入器错过解除限速或调速。
type bucketState struct {
	bucket  *ratelimit.Bucket
	changed chan struct{}
	bulk    atomic.Pointer[bulkQueue]
}

type bulkQueue struct {
	turn chan struct{}
}

type DynamicBucket struct {
	v atomic.Pointer[bucketState]
}

func NewDynamicBucket(rate int64) *DynamicBucket {
	d := &DynamicBucket{}
	d.Update(rate)
	return d
}

func (d *DynamicBucket) Get() *ratelimit.Bucket {
	if s := d.v.Load(); s != nil {
		return s.bucket
	}
	return nil
}

func (d *DynamicBucket) Update(rate int64) {
	current := d.Get()
	if (rate <= 0 && current == nil) || (current != nil && current.Capacity() == rate) {
		return
	}
	var next *bucketState
	if rate > 0 {
		// 面板速率以整数 Mbps 下发，每毫秒补充 125 B/Mbps，保留一秒突发容量。
		var bucket *ratelimit.Bucket
		if rate%1000 == 0 {
			bucket = ratelimit.NewBucketWithQuantum(time.Millisecond, rate, rate/1000)
		} else {
			bucket = ratelimit.NewBucketWithRate(float64(rate), rate)
		}
		next = &bucketState{bucket: bucket, changed: make(chan struct{})}
	}
	if old := d.v.Swap(next); old != nil {
		close(old.changed)
	}
}

func NewRateLimitWriter(registration context.Context, writer buf.Writer, limiter *DynamicBucket) buf.Writer {
	return &Writer{
		registration: registration,
		writer:       writer,
		limiter:      limiter,
	}
}

func (w *Writer) Close() error {
	return common.Close(w.writer)
}

func (w *Writer) Interrupt() {
	common.Interrupt(w.writer)
}

// 小批次可直接预留。大批次只在余额不足时排队，每个桶同时仅允许
// 一个大批次分段申请令牌。排队结束后再交给底层写入器，不拆包、不持锁写网络。
const smallBatch = 2 * 1024 // 按整个 MultiBuffer 的字节数判断。

func (s *bucketState) waitBulk(ctx context.Context, remaining int64) {
	q := s.bulk.Load()
	// 队列空闲时优先走余额充足的路径。是否能扣款始终由令牌桶原子判断。
	if q == nil || len(q.turn) == 0 {
		remaining -= s.bucket.TakeAvailable(remaining)
		if remaining == 0 {
			return
		}
	}
	if q == nil {
		s.bulk.CompareAndSwap(nil, &bulkQueue{turn: make(chan struct{}, 1)})
		q = s.bulk.Load()
	}
	select {
	case q.turn <- struct{}{}:
		defer func() { <-q.turn }()
	case <-ctx.Done():
		return
	case <-s.changed:
		return
	}

	// 每次最多预留 50 ms 的速率额度，其余令牌在等候期间仍可供小包使用。
	capacity := s.bucket.Capacity()
	quantum := max(1, capacity/20)
	lookahead := capacity
	var timer *time.Timer
	remaining -= s.bucket.TakeAvailable(remaining)
	for remaining > 0 {
		n := min(remaining, quantum)
		remaining -= n
		delay := s.bucket.Take(n)
		if delay <= 0 {
			continue
		}
		// 没有竞争时一次等到预计补足，最多预测一桶。醒来后只扣实际可用量。
		extra := min(remaining, lookahead)
		delay += time.Duration((extra*1000+capacity-1)/capacity) * time.Millisecond
		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			timer.Reset(delay)
		}
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		case <-s.changed:
			timer.Stop()
			return
		}
		if remaining > 0 {
			got := s.bucket.TakeAvailable(remaining)
			remaining -= got
			if got < extra {
				// 小包正在消耗额度，改用分段预留，保证大批次继续推进。
				lookahead = 0
			}
		}
	}
}

func (w *Writer) WriteMultiBuffer(mb buf.MultiBuffer) error {
	for {
		state := w.limiter.v.Load()
		if state == nil {
			break
		}
		n := int64(mb.Len())
		if n > smallBatch {
			state.waitBulk(w.registration, n)
		} else if delay := state.bucket.Take(n); delay > 0 {
			select {
			case <-time.After(delay):
			case <-w.registration.Done():
			case <-state.changed:
			}
		}
		// 旧桶中的预留随调速废弃。重新申请新额度，不重复写入或计量。
		if w.limiter.v.Load() == state || w.registration.Err() != nil {
			break
		}
	}
	if err := w.registration.Err(); err != nil {
		buf.ReleaseMulti(mb)
		return err
	}
	return w.writer.WriteMultiBuffer(mb)
}
