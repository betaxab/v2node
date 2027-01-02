package dispatcher

import (
	"time"

	"github.com/wyx2685/v2node/common/counter"
	"github.com/xtls/xray-core/common/buf"
)

var _ buf.TimeoutReader = (*CounterReader)(nil)

type CounterReader struct {
	Reader  buf.TimeoutReader
	Counter *counter.Direction
}

// Xray 的 CopyOnceTimeout 遇到错误会跳过整批数据。仅当数据与错误同时到达时
// 延后交付错误，不给每条连接增加常驻状态。普通复制可以直接处理数据和错误。
func (c *CounterReader) ReadMultiBufferTimeout(timeout time.Duration) (buf.MultiBuffer, error) {
	mb, err := c.Reader.ReadMultiBufferTimeout(timeout)
	if n := mb.Len(); n > 0 {
		c.Counter.Add(int64(n))
		if err != nil {
			if err != buf.ErrReadTimeout {
				c.Reader = terminalReader{err}
			}
			return mb, nil
		}
	}
	return mb, err
}

func (c *CounterReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := c.Reader.ReadMultiBuffer()
	if n := mb.Len(); n > 0 {
		c.Counter.Add(int64(n))
	}
	return mb, err
}

type terminalReader struct{ err error }

func (r terminalReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return nil, r.err
}

func (r terminalReader) ReadMultiBufferTimeout(time.Duration) (buf.MultiBuffer, error) {
	return nil, r.err
}
