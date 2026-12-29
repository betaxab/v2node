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

type DynamicBucket struct {
	v atomic.Pointer[ratelimit.Bucket]
}

func NewDynamicBucket(rate int64) *DynamicBucket {
	d := &DynamicBucket{}
	d.Update(rate)
	return d
}

func (d *DynamicBucket) Get() *ratelimit.Bucket {
	return d.v.Load()
}

func (d *DynamicBucket) Update(rate int64) {
	if rate <= 0 {
		d.v.Store(nil)
		return
	}
	if current := d.Get(); current != nil && current.Capacity() == rate {
		return
	}
	d.v.Store(ratelimit.NewBucketWithQuantum(time.Second, rate, rate))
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

func (w *Writer) WriteMultiBuffer(mb buf.MultiBuffer) error {
	limiter := w.limiter.Get()
	if limiter != nil {
		// Take 与 Wait 使用相同的令牌预留规则，等待期间允许注销打断。
		if delay := limiter.Take(int64(mb.Len())); delay > 0 {
			select {
			case <-time.After(delay):
			case <-w.registration.Done():
			}
		}
	}
	if err := w.registration.Err(); err != nil {
		buf.ReleaseMulti(mb)
		return err
	}
	return w.writer.WriteMultiBuffer(mb)
}
