package rate

import (
	"bytes"
	"context"
	"errors"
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
