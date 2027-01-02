package limiter

import (
	"net/netip"
	"strings"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
)

// 首次通过设备检查后才创建。活跃、周期内出现和上一轮快照共用一个 IP 索引。
// 以下状态均由所属注册实例的 mu 保护，关闭旧流不用再查节点用户表。
type deviceSet struct {
	// 单 IP 直接随用户的设备状态分配，出现第二个 IP 才创建索引。
	firstIP string
	first   Device
	ips     map[string]*Device
	active  int // 当前有流的 IP 数
	pending int // 活跃但尚未计入上一轮快照的 IP 数
}

// Device 由同一注册代次、同一 IP 的流共享。
type Device struct {
	user     *userState
	flows    int
	seen     bool
	previous bool
}

func normalizeIP(ip string) string {
	// 调度入口的 IP.String() 已经规范化地址。兼容直接传入的 IPv4 映射地址。
	if strings.Contains(ip, ":") {
		if addr, err := netip.ParseAddr(ip); err == nil && addr.Is4In6() {
			return addr.Unmap().String()
		}
	}
	return ip
}

// 调用方持节点读锁和用户锁。同一活跃 IP 增加流不占新设备名额。
func (l *Limiter) recordIP(u *userState, ip string) *Device {
	set := u.devices
	var d *Device
	if set != nil {
		if set.ips != nil {
			d = set.ips[ip]
		} else if set.firstIP == ip {
			d = &set.first
		}
		if d != nil && d.flows > 0 {
			d.flows++
			d.seen = true
			return d
		}
	}
	if limit := u.deviceLimit; limit > 0 {
		active, pending := 0, 0
		if set != nil {
			active, pending = set.active, set.pending
		}
		// 面板返回全局数量，可能已包含上一轮的本机 IP。只叠加新增的活跃 IP。
		if active >= limit || ((d == nil || !d.previous) && l.aliveList[u.uid] >= limit-pending) {
			return nil
		}
	}
	if set == nil {
		set = &deviceSet{firstIP: ip, first: Device{user: u}}
		d = &set.first
		u.devices = set
		l.online.Store(u, struct{}{})
	} else if d == nil {
		if set.ips == nil {
			set.ips = map[string]*Device{set.firstIP: &set.first}
			set.firstIP = ""
		}
		d = &Device{user: u}
		set.ips[ip] = d
	}
	d.flows = 1
	d.seen = true
	set.active++
	if !d.previous {
		set.pending++
	}
	return d
}

// Release 在调度完成时归还设备名额。每次成功准入对应一次调用。
func (d *Device) Release() {
	if d == nil {
		return
	}
	u := d.user
	u.mu.Lock()
	defer u.mu.Unlock()
	d.flows--
	if d.flows == 0 {
		u.devices.active--
		if !d.previous {
			u.devices.pending--
		}
	}
}

func (d *Device) rotate(eligible bool) bool {
	d.previous = eligible && (d.flows > 0 || d.seen)
	d.seen = false
	return d.previous
}

// GetOnlineDevice 轮换本周期快照。长连接每轮上报，周期内已结束的短连接上报一次。
// 上一轮的 IP 再保留一轮供面板满额时的重连判断，始终隔离不同用户和注册代次。
func (l *Limiter) GetOnlineDevice() (*[]panel.OnlineUser, error) {
	return l.OnlineDevices(0)
}

// OnlineDevices 在流量采集之后调用。按本周期上下行合计过滤，不改变计费累计值。
func (l *Limiter) OnlineDevices(minBytes int64) (*[]panel.OnlineUser, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var online []panel.OnlineUser
	l.online.Range(func(key, _ any) bool {
		u := key.(*userState)
		u.mu.Lock()
		set := u.devices
		eligible := minBytes <= 0 || l.Traffic.IntervalBytes(format.UserTagFromEmail(u.email)) >= minBytes
		set.pending = 0
		if !eligible {
			// 未进入上报的活跃 IP 仍占本地名额，也不能享受上轮 IP 的重连例外。
			set.pending = set.active
		}
		if set.ips == nil {
			if set.first.rotate(eligible) {
				online = append(online, panel.OnlineUser{UID: u.uid, IP: set.firstIP})
			} else if set.first.flows == 0 {
				u.devices = nil
			}
		} else {
			for ip, d := range set.ips {
				if d.rotate(eligible) {
					online = append(online, panel.OnlineUser{UID: u.uid, IP: ip})
				} else if d.flows == 0 {
					delete(set.ips, ip)
				}
			}
			if len(set.ips) == 0 {
				u.devices = nil
			}
		}
		if u.devices == nil {
			l.online.Delete(u)
		}
		u.mu.Unlock()
		return true
	})
	return &online, nil
}
