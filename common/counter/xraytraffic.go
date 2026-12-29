package counter

import (
	fstats "github.com/xtls/xray-core/features/stats"
)

var _ fstats.Counter = (*XrayTrafficCounter)(nil)

type XrayTrafficCounter struct {
	V *Direction
}

func (c *XrayTrafficCounter) Value() int64 {
	return c.V.Load()
}

func (c *XrayTrafficCounter) Set(newValue int64) int64 {
	return c.V.Swap(newValue)
}

func (c *XrayTrafficCounter) Add(delta int64) int64 {
	return c.V.Add(delta)
}
