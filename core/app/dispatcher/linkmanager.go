package dispatcher

import (
	"context"

	"github.com/wyx2685/v2node/limiter"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// 只有节点初始化和用户注册可以创建节点，旧连接不能在节点关闭后重建索引。
func (d *DefaultDispatcher) EnsureNode(tag, nodeType string, capacity int) *limiter.Limiter {
	if node := d.Node(tag); node != nil {
		return node
	}
	value, _ := d.nodes.LoadOrStore(tag, limiter.New(nodeType, capacity))
	return value.(*limiter.Limiter)
}

func (d *DefaultDispatcher) Node(tag string) *limiter.Limiter {
	value, _ := d.nodes.Load(tag)
	node, _ := value.(*limiter.Limiter)
	return node
}

func (d *DefaultDispatcher) RemoveNode(tag string) {
	if value, ok := d.nodes.LoadAndDelete(tag); ok {
		value.(*limiter.Limiter).Close()
	}
}

func (d *DefaultDispatcher) trackLink(in *session.Inbound) (*limiter.Admission, error) {
	node := d.Node(in.Tag)
	if node == nil {
		return nil, errors.New("node removed: ", in.Tag)
	}
	return node.Admit(in.User.Email, in.Source.Address.IP().String(), in.Source.Network == net.Network_TCP)
}

// 保留原会话上下文。只在用户注销时中断阻塞的 I/O，流正常结束时解除回调。
func bindLink(l *limiter.Admission, parent context.Context, interrupt func()) (context.Context, func()) {
	if l == nil {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	// stop 成功和注销回调只会执行其中一条释放路径。仅保留共享 IP 引用。
	device := l.Device
	stop := context.AfterFunc(l.Registration, func() {
		device.Release()
		cancel()
		interrupt()
	})
	if l.Registration.Err() != nil {
		cancel()
	}
	return ctx, func() {
		if stop() {
			device.Release()
		}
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
