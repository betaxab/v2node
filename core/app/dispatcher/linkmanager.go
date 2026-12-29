package dispatcher

import (
	"sync"

	"github.com/wyx2685/v2node/common/counter"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/proxy/anytls"
	hyaccount "github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/proxy/tuic"
)

type ManagedWriter struct {
	writer  buf.Writer
	manager *LinkManager
}

func (w *ManagedWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	return w.writer.WriteMultiBuffer(mb)
}

func (w *ManagedWriter) Close() error {
	w.manager.RemoveWriter(w)
	return common.Close(w.writer)
}

type LinkManager struct {
	user   *protocol.MemoryUser
	links  map[*ManagedWriter]buf.Reader
	mu     sync.RWMutex
	closed bool
}

// TUIC and AnyTLS do not attach an account cancellation context to streams.
func needsLinkTracking(user *protocol.MemoryUser) bool {
	switch user.Account.(type) {
	case *tuic.MemoryAccount, *anytls.MemoryAccount:
		return true
	default:
		return false
	}
}

func (d *DefaultDispatcher) RegisterUser(user *protocol.MemoryUser) {
	manager := &LinkManager{user: user}
	if old, ok := d.linkManagers.Swap(user.Email, manager); ok {
		old.(*LinkManager).CloseAll()
	}
}

func (d *DefaultDispatcher) UnregisterUser(email string) {
	if old, ok := d.linkManagers.LoadAndDelete(email); ok {
		old.(*LinkManager).CloseAll()
	}
}

// Hysteria2 的端口变体会复制用户，但仍共享该次注册的取消上下文。
func (m *LinkManager) matches(user *protocol.MemoryUser) bool {
	if m.user == user {
		return true
	}
	original, ok := m.user.Account.(*hyaccount.MemoryAccount)
	variant, isHy := user.Account.(*hyaccount.MemoryAccount)
	return ok && isHy && original.Ctx != nil && original.Ctx == variant.Ctx
}

// 在注销关闭当前用户之前绑定计数器，防止旧连接在删除后创建新的计数器。
func (d *DefaultDispatcher) trackLink(tag string, user *protocol.MemoryUser, writer buf.Writer, reader buf.Reader) (buf.Writer, *counter.TrafficStorage) {
	value, ok := d.linkManagers.Load(user.Email)
	if !ok {
		return nil, nil
	}
	manager := value.(*LinkManager)
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed || !manager.matches(user) {
		return nil, nil
	}
	storage := d.trafficCounter(tag).GetCounter(user.Email)
	if !needsLinkTracking(user) {
		return writer, storage
	}
	if manager.links == nil {
		manager.links = make(map[*ManagedWriter]buf.Reader)
	}
	managed := &ManagedWriter{writer: writer, manager: manager}
	manager.links[managed] = reader
	return managed, storage
}

func (m *LinkManager) RemoveWriter(writer *ManagedWriter) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		delete(m.links, writer)
	}
}

func (m *LinkManager) CloseAll() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true

	links := m.links
	m.links = nil
	m.mu.Unlock()

	for w, r := range links {
		common.Close(w.writer)
		common.Interrupt(r)
	}
}
