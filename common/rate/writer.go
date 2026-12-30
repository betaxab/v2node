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

func (w *Writer) WriteMultiBuffer(mb buf.MultiBuffer) error {
	for {
		state := w.limiter.v.Load()
		if state == nil {
			break
		}
		if delay := state.bucket.Take(int64(mb.Len())); delay > 0 {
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
