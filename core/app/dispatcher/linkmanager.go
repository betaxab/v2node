package dispatcher

import (
	"context"
	"sync"

	"github.com/wyx2685/v2node/common/counter"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/common/rate"
	"github.com/wyx2685/v2node/limiter"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// 每次注册独享一个取消信号。同名用户重加时，旧流仍绑定原来的信号。
type LinkManager struct {
	email  string
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
}

func (d *DefaultDispatcher) RegisterUser(email string) {
	ctx, cancel := context.WithCancel(context.Background())
	manager := &LinkManager{email: email, ctx: ctx, cancel: cancel}
	if old, ok := d.linkManagers.Swap(format.UserTagFromEmail(email), manager); ok {
		old.(*LinkManager).CloseAll()
	}
}

func (d *DefaultDispatcher) RegisteredEmail(userTag string) (string, bool) {
	value, ok := d.linkManagers.Load(userTag)
	if !ok {
		return "", false
	}
	return value.(*LinkManager).email, true
}

func (d *DefaultDispatcher) UnregisterUser(userTag string) {
	if old, ok := d.linkManagers.LoadAndDelete(userTag); ok {
		old.(*LinkManager).CloseAll()
	}
}

func (m *LinkManager) CloseAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cancel()
}

type userLink struct {
	registration context.Context
	storage      *counter.TrafficStorage
	bucket       *rate.DynamicBucket
}

// 在同一把锁内校验注册代次、检查设备并绑定计数器，旧连接不能占用新用户的额度。
func (d *DefaultDispatcher) trackLink(in *session.Inbound) (*userLink, error) {
	key := format.UserTagFromEmail(in.User.Email)
	value, ok := d.linkManagers.Load(key)
	if !ok {
		return nil, errors.New("user removed")
	}
	manager := value.(*LinkManager)
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.ctx.Err() != nil || manager.email != in.User.Email {
		return nil, errors.New("user removed")
	}
	limit, err := limiter.GetLimiter(in.Tag)
	if err != nil {
		return nil, errors.New("get limiter ", in.Tag, " error: ", err)
	}
	bucket, rejected := limit.CheckLimit(key, in.Source.Address.IP().String(), in.Source.Network == net.Network_TCP)
	if rejected {
		return nil, errors.New("Limited ", key, " by conn or ip")
	}
	return &userLink{registration: manager.ctx, storage: d.trafficCounter(in.Tag).GetCounter(key), bucket: bucket}, nil
}

// 保留原会话上下文。只在用户注销时中断阻塞的 I/O，流正常结束时解除回调。
func (l *userLink) bind(parent context.Context, interrupt func()) (context.Context, func()) {
	if l == nil {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(l.registration, func() {
		cancel()
		interrupt()
	})
	if l.registration.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stop()
		cancel()
	}
}

// 某些读写包装器不支持中断。仅当底层连接明确属于这个注册代次时才关闭它。
func streamInterrupt(in *session.Inbound, reader buf.Reader, writer buf.Writer) func() {
	conn := stat.TryUnwrapStatsConn(in.Conn)
	if owned, ok := conn.(interface{ User() *protocol.MemoryUser }); ok {
		if user := owned.User(); user != nil && user.Email == in.User.Email {
			return func() { _ = conn.Close() }
		}
	}
	return func() {
		common.Interrupt(reader)
		common.Interrupt(writer)
	}
}
