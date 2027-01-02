package counter

import (
	"sync"
	"sync/atomic"
)

type TrafficCounter struct {
	collectLock sync.Mutex
	Counters    sync.Map
	retired     sync.Map // *TrafficStorage -> 原 UID，只保留有待提取尾量的连接。
}

type TrafficStorage struct {
	UpCounter   Direction
	DownCounter Direction
	carried     int64        // 上次采集时尚未结算的字节，由 collectLock 保护。
	interval    atomic.Int64 // 最近一次采集周期的新增流量，供在线设备过滤。
}

// Direction 保持正常连接的写入无锁。移除后，旧连接的每次写入都会重新登记尾量。
type Direction struct {
	atomic.Int64
	retired atomic.Pointer[retiredTraffic]
}

type retiredTraffic struct {
	pending *sync.Map
	storage *TrafficStorage
	uid     int
}

func (d *Direction) Add(delta int64) int64 {
	n := d.Int64.Add(delta)
	if r := d.retired.Load(); r != nil {
		r.pending.Store(r.storage, r.uid)
	}
	return n
}

// 调用方串行执行采集。阈值只决定是否提取，批次值以交换结果为准。
func (s *TrafficStorage) drain(threshold int64) (up, down int64) {
	total := s.UpCounter.Load() + s.DownCounter.Load()
	if total <= threshold {
		s.interval.Store(total - s.carried)
		s.carried = total
		return 0, 0
	}
	// 越过结算阈值后以实际交换量为准，包含判断和交换之间的写入。
	up, down = s.UpCounter.Swap(0), s.DownCounter.Swap(0)
	s.interval.Store(up + down - s.carried)
	s.carried = 0
	return up, down
}

// Retire 将旧连接与同名新用户分离。先发布写入通知，再登记已有计数。
func (c *TrafficCounter) Retire(email string, uid int) {
	v, ok := c.Counters.LoadAndDelete(email)
	if !ok {
		return
	}
	s := v.(*TrafficStorage)
	r := &retiredTraffic{pending: &c.retired, storage: s, uid: uid}
	s.UpCounter.retired.Store(r)
	s.DownCounter.retired.Store(r)
	c.retired.Store(s, uid)
}

// Drain 在用户映射读锁内调用。按节点串行采集，避免多个采集者拆分同一笔达标流量。
func (c *TrafficCounter) Drain(lookupUID func(string) int, threshold int64, collect func(uid int, up, down int64)) {
	c.collectLock.Lock()
	defer c.collectLock.Unlock()
	c.Counters.Range(func(key, value any) bool {
		up, down := value.(*TrafficStorage).drain(threshold)
		if up == 0 && down == 0 {
			return true
		}
		if uid := lookupUID(key.(string)); uid != 0 {
			collect(uid, up, down)
		} else {
			// 已注销用户的尾量由 retired 结算。这里仅清理无归属的活动计数器。
			c.Counters.CompareAndDelete(key, value)
		}
		return true
	})
	c.retired.Range(func(key, value any) bool {
		// 先摘除再交换。并发写入要么已经计入本轮，要么会重新登记到下一轮。
		c.retired.Delete(key)
		s := key.(*TrafficStorage)
		up, down := s.UpCounter.Swap(0), s.DownCounter.Swap(0)
		if up != 0 || down != 0 {
			collect(value.(int), up, down)
		}
		return true
	})
}

func NewTrafficCounter() *TrafficCounter {
	return &TrafficCounter{}
}

func (c *TrafficCounter) GetCounter(uuid string) *TrafficStorage {
	if cts, ok := c.Counters.Load(uuid); ok {
		return cts.(*TrafficStorage)
	}
	newStorage := &TrafficStorage{}
	if cts, loaded := c.Counters.LoadOrStore(uuid, newStorage); loaded {
		return cts.(*TrafficStorage)
	}
	return newStorage
}

// IntervalBytes 只读取当前注册实例。注销后的尾量可结算，但不能让新实例上线。
func (c *TrafficCounter) IntervalBytes(key string) int64 {
	if v, ok := c.Counters.Load(key); ok {
		return v.(*TrafficStorage).interval.Load()
	}
	return 0
}

func (c *TrafficCounter) GetUpCount(uuid string) int64 {
	if cts, ok := c.Counters.Load(uuid); ok {
		return cts.(*TrafficStorage).UpCounter.Load()
	}
	return 0
}

func (c *TrafficCounter) GetDownCount(uuid string) int64 {
	if cts, ok := c.Counters.Load(uuid); ok {
		return cts.(*TrafficStorage).DownCounter.Load()
	}
	return 0
}

func (c *TrafficCounter) Len() int {
	length := 0
	c.Counters.Range(func(_, _ interface{}) bool {
		length++
		return true
	})
	return length
}

func (c *TrafficCounter) Reset(uuid string) {
	c.collectLock.Lock()
	defer c.collectLock.Unlock()
	if cts, ok := c.Counters.Load(uuid); ok {
		s := cts.(*TrafficStorage)
		s.UpCounter.Store(0)
		s.DownCounter.Store(0)
		s.carried = 0
		s.interval.Store(0)
	}
}

func (c *TrafficCounter) Delete(uuid string) {
	c.Counters.Delete(uuid)
}

func (c *TrafficCounter) Rx(uuid string, n int) {
	cts := c.GetCounter(uuid)
	cts.DownCounter.Add(int64(n))
}

func (c *TrafficCounter) Tx(uuid string, n int) {
	cts := c.GetCounter(uuid)
	cts.UpCounter.Add(int64(n))
}
