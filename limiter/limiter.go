package limiter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/counter"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/common/rate"
)

// 一个节点只维护一份用户索引。准入和采集持读锁，注册、注销和在线快照轮换持写锁。
type Limiter struct {
	mu         sync.RWMutex
	users      map[string]*userState // TagUUID -> 当前注册代次，nil 表示节点已关闭
	nodeType   string
	SpeedLimit int // Mbps
	aliveList  map[int]int
	aliveTimer *time.Timer
	online     sync.Map // *userState -> struct{}，仅索引需要轮换的用户
	Traffic    counter.TrafficCounter
	flows      atomic.Int64 // 每个调度持有一个引用，节点开放准入期间再持有一个。
	drained    chan struct{}
	finish     func() // 节点内共享，异步调度只持有此回调，无需长期保留 Admission。
}

type userState struct {
	mu          sync.Mutex
	email       string
	uid         int
	ctx         context.Context
	cancel      context.CancelFunc
	bucket      *rate.DynamicBucket
	speedLimit  int
	deviceLimit int
	dynamic     *dynamicLimit
	devices     *deviceSet
}

type dynamicLimit struct {
	mbps   int
	expire time.Time
	timer  *time.Timer
}

// Admission 只持有本次准入的资源，用户重加后旧流仍引用原来的计数器和取消信号。
type Admission struct {
	Registration context.Context
	Storage      *counter.TrafficStorage
	Bucket       *rate.DynamicBucket
	Device       *Device
	Finish       func() // 在调度函数真正返回时执行一次，注销时读写可能尚未结束。
}

func New(nodeType string, capacity int) *Limiter {
	l := &Limiter{nodeType: nodeType, users: make(map[string]*userState, capacity), drained: make(chan struct{})}
	l.flows.Store(1)
	l.finish = l.finishFlow
	return l
}

func (l *Limiter) Registration(key string) (email string, uid int, ok bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if u := l.users[key]; u != nil {
		return u.email, u.uid, true
	}
	return "", 0, false
}

func (l *Limiter) RegisterUser(email string, info panel.UserInfo) error {
	key := format.UserTagFromEmail(email)
	l.mu.Lock()
	if l.users == nil {
		l.mu.Unlock()
		return errors.New("node closed")
	}
	old := l.removeLocked(key)
	l.users[key] = &userState{email: email, uid: info.Id, speedLimit: info.SpeedLimit, deviceLimit: info.DeviceLimit}
	l.mu.Unlock()
	if old != nil {
		old()
	}
	return nil
}

// 写锁保证已通过检查的连接都拿到了旧计数器。先摘除，再在锁外触发中断。
func (l *Limiter) removeLocked(key string) context.CancelFunc {
	u := l.users[key]
	if u == nil {
		return nil
	}
	delete(l.users, key)
	u.clearDynamic()
	l.online.Delete(u)
	delete(l.aliveList, u.uid)
	l.Traffic.Retire(key, u.uid)
	return u.cancel
}

func (l *Limiter) UnregisterUser(key string) {
	l.mu.Lock()
	cancel := l.removeLocked(key)
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (l *Limiter) Close() {
	l.mu.Lock()
	users := l.users
	if users == nil {
		l.mu.Unlock()
		return
	}
	// 摘除节点后仍需按原 UID 结算，包括中断过程中迟到的写入。
	for key, u := range users {
		l.Traffic.Retire(key, u.uid)
	}
	l.users = nil
	l.clearAliveLocked()
	l.online.Clear()
	l.mu.Unlock()
	for _, u := range users {
		u.clearDynamic()
		if u.cancel != nil {
			u.cancel()
		}
	}
	l.finishFlow()
}

func (l *Limiter) finishFlow() {
	if l.flows.Add(-1) == 0 {
		close(l.drained)
	}
}

func (l *Limiter) Drained() <-chan struct{} {
	return l.drained
}

func (l *Limiter) DrainTraffic(threshold int64, collect func(int, int64, int64)) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	l.Traffic.Drain(func(key string) int {
		if u := l.users[key]; u != nil {
			return u.uid
		}
		return 0
	}, threshold, collect)
}

// TakeTraffic 普通采集和关闭结算使用同一套 UID 合并规则。
func (l *Limiter) TakeTraffic(mintraffic int) []panel.UserTraffic {
	// HTTP 客户端按 UID 写入映射，同一批中的旧连接和新用户必须先合并。
	var result []panel.UserTraffic
	indices := make(map[int]int)
	collect := func(uid int, up, down int64) {
		if uid == 0 || (up == 0 && down == 0) {
			return
		}
		i, found := indices[uid]
		if !found {
			i = len(result)
			indices[uid] = i
			result = append(result, panel.UserTraffic{UID: uid})
		}
		result[i].Upload += up
		result[i].Download += down
	}
	l.DrainTraffic(int64(mintraffic)*1000, collect)
	return result
}

func (u *userState) clearDynamic() {
	if d := u.dynamic; d != nil && d.timer != nil {
		d.timer.Stop()
	}
	u.dynamic = nil
}

// 调用方持节点读锁和用户锁。只为已准入且设置了临时限速的用户安排到期回调。
func (l *Limiter) refreshBucket(u *userState) *rate.DynamicBucket {
	mbps := determineSpeedLimit(l.SpeedLimit, u.speedLimit)
	if d := u.dynamic; d != nil {
		if remaining := time.Until(d.expire); remaining <= 0 {
			u.clearDynamic()
		} else {
			mbps = determineSpeedLimit(mbps, d.mbps)
			if d.timer == nil {
				d.timer = time.AfterFunc(remaining, func() { l.expireLimit(u, d) })
			}
		}
	}
	// 旧流保留共享引用以响应调速。新流不限速时不挂写入器，保留 Xray 的 splice 判断。
	if mbps <= 0 {
		if u.bucket != nil {
			u.bucket.Update(0)
		}
		return nil
	}
	limit := int64(mbps) * 1_000_000 / 8
	if u.bucket == nil {
		u.bucket = rate.NewDynamicBucket(limit)
	} else {
		u.bucket.Update(limit)
	}
	return u.bucket
}

func (l *Limiter) expireLimit(u *userState, d *dynamicLimit) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	// Stop 不能撤回已开始执行的回调。旧代次或续期前的回调不能清除新配置。
	if l.users[format.UserTagFromEmail(u.email)] != u {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.dynamic == d {
		u.dynamic = nil
		l.refreshBucket(u)
	}
}

func (l *Limiter) UpdateAliveList(alive map[int]int) {
	l.UpdateAliveListFor(alive, 0)
}

func (l *Limiter) clearAliveLocked() {
	if l.aliveTimer != nil {
		l.aliveTimer.Stop()
		l.aliveTimer = nil
	}
	l.aliveList = nil
}

// UpdateAliveListFor 每个节点最多保留一个过期计时器。准入无需读取时钟。
// ttl 为零时由调用方管理快照寿命。有效空快照立即移除旧限制。
func (l *Limiter) UpdateAliveListFor(alive map[int]int, ttl time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.users == nil {
		return
	}
	l.clearAliveLocked()
	if len(alive) == 0 {
		return
	}
	l.aliveList = alive
	if ttl > 0 {
		var timer *time.Timer
		timer = time.AfterFunc(ttl, func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			// Stop 无法撤回已经启动的回调，旧计时器不能清掉新快照。
			if l.aliveTimer == timer {
				l.aliveList = nil
				l.aliveTimer = nil
			}
		})
		l.aliveTimer = timer
	}
}

func (l *Limiter) UpdateLimits(tag string, modified []panel.UserInfo) {
	for _, info := range modified {
		key := format.UserTag(tag, info.Uuid)
		l.mu.RLock()
		if u := l.users[key]; u != nil && u.uid == info.Id {
			u.mu.Lock()
			u.speedLimit = info.SpeedLimit
			u.deviceLimit = info.DeviceLimit
			if u.bucket != nil {
				l.refreshBucket(u)
			}
			u.mu.Unlock()
		}
		l.mu.RUnlock()
	}
}

func (l *Limiter) UpdateDynamicSpeedLimit(tag, uuid string, limit int, expire time.Time) error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	u := l.users[format.UserTag(tag, uuid)]
	if u == nil {
		return errors.New("not found")
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.clearDynamic()
	if limit > 0 && expire.After(time.Now()) {
		u.dynamic = &dynamicLimit{mbps: limit, expire: expire}
	}
	if u.bucket != nil {
		l.refreshBucket(u)
	}
	return nil
}

func (l *Limiter) Admit(email, ip string, tcp bool) (*Admission, error) {
	key := format.UserTagFromEmail(email)
	l.mu.RLock()
	defer l.mu.RUnlock()
	u := l.users[key]
	if u == nil || u.email != email {
		return nil, errors.New("user removed")
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	var ipDevice *Device
	if tcp || l.nodeType == "hysteria2" || l.nodeType == "tuic" {
		ipDevice = l.recordIP(u, normalizeIP(ip))
		if ipDevice == nil {
			return nil, errors.New("Limited " + key + " by conn or ip")
		}
	}
	if u.ctx == nil {
		u.ctx, u.cancel = context.WithCancel(context.Background())
	}
	l.flows.Add(1)
	return &Admission{Registration: u.ctx, Storage: l.Traffic.GetCounter(key), Bucket: l.refreshBucket(u), Device: ipDevice, Finish: l.finish}, nil
}

type UserIpList struct {
	Uid    int      `json:"Uid"`
	IpList []string `json:"Ips"`
}
