package limiter

import (
	"context"
	"errors"
	"strings"
	"sync"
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
	online     sync.Map // TagUUID -> map[IP]UID，由对应用户锁保护
	previous   sync.Map // IP -> UID
	Traffic    counter.TrafficCounter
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
}

func New(nodeType string, capacity int) *Limiter {
	return &Limiter{nodeType: nodeType, users: make(map[string]*userState, capacity)}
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
	l.online.Delete(key)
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
	l.users = nil
	l.mu.Unlock()
	for _, u := range users {
		u.clearDynamic()
		if u.cancel != nil {
			u.cancel()
		}
	}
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
	l.mu.Lock()
	defer l.mu.Unlock()
	l.aliveList = alive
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
	if tcp || l.nodeType == "hysteria2" || l.nodeType == "tuic" {
		if !l.recordIP(key, strings.TrimPrefix(ip, "::ffff:"), u) {
			return nil, errors.New("Limited " + key + " by conn or ip")
		}
	}
	if u.ctx == nil {
		u.ctx, u.cancel = context.WithCancel(context.Background())
	}
	return &Admission{Registration: u.ctx, Storage: l.Traffic.GetCounter(key), Bucket: l.refreshBucket(u)}, nil
}

// 调用方持节点读锁和用户锁。只记录通过准入的 IP，保留上一轮在线设备的判断规则。
func (l *Limiter) recordIP(key, ip string, u *userState) bool {
	value, _ := l.online.Load(key)
	ips, _ := value.(map[string]int)
	if _, ok := ips[ip]; ok {
		return true
	}
	if uid, ok := l.previous.Load(ip); ok {
		if uid == u.uid {
			l.previous.Delete(ip)
		}
	} else if u.deviceLimit > 0 && u.deviceLimit <= l.aliveList[u.uid] {
		return false
	}
	if ips == nil {
		ips = make(map[string]int)
		l.online.Store(key, ips)
	}
	ips[ip] = u.uid
	return true
}

func (l *Limiter) GetOnlineDevice() (*[]panel.OnlineUser, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var onlineUser []panel.OnlineUser
	l.previous.Clear()
	l.online.Range(func(key, value any) bool {
		for ip, uid := range value.(map[string]int) {
			l.previous.Store(ip, uid)
			onlineUser = append(onlineUser, panel.OnlineUser{UID: uid, IP: ip})
		}
		return true
	})
	l.online.Clear()
	return &onlineUser, nil
}

type UserIpList struct {
	Uid    int      `json:"Uid"`
	IpList []string `json:"Ips"`
}
