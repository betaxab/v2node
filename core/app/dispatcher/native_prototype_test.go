package dispatcher

import (
	"context"
	"errors"

	"github.com/wyx2685/v2node/common/counter"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/common/rate"
	native "github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	routingSession "github.com/xtls/xray-core/features/routing/session"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport"
)

// P2-2 仅在测试中组装。保留本地准入、计量、限速和管道的所有权，
// 将两种入口的嗅探、选路和出站调用交给同步的 Xray DispatchLink。
type nativePrototype struct {
	*DefaultDispatcher
	delegate native.DefaultDispatcher
}

var _ routing.Dispatcher = (*nativePrototype)(nil)

// 只向原生调度器屏蔽用户统计。节点上报仍取自本地 TrafficStorage。
type localStatsOnly struct{ policy.Manager }

func (m localStatsOnly) ForLevel(level uint32) policy.Session {
	p := m.Manager.ForLevel(level)
	p.Stats = policy.Stats{}
	return p
}

type businessRouter struct{ routing.Router }

func (r businessRouter) PickRoute(ctx routing.Context) (routing.Route, error) {
	if c, ok := ctx.(*routingSession.Context); ok && c.Inbound != nil && c.Inbound.User != nil {
		route, in, user := *c, *c.Inbound, *c.Inbound.User
		user.Email = format.UserTagFromEmail(user.Email)
		in.User = &user
		route.Inbound = &in
		ctx = &route
	}
	return r.Router.PickRoute(ctx)
}

// 原生嗅探结束后不复查取消状态。这里能拦截出站调用，但此时选路和访问日志已经完成。
type guardedOutbounds struct{ outbound.Manager }
type guardedHandler struct{ outbound.Handler }

func guardHandler(h outbound.Handler) outbound.Handler {
	if h == nil {
		return nil
	}
	return guardedHandler{h}
}

func (m guardedOutbounds) GetDefaultHandler() outbound.Handler {
	return guardHandler(m.Manager.GetDefaultHandler())
}

func (m guardedOutbounds) GetHandler(tag string) outbound.Handler {
	return guardHandler(m.Manager.GetHandler(tag))
}

func (h guardedHandler) Dispatch(ctx context.Context, link *transport.Link) {
	if ctx.Err() != nil {
		common.Interrupt(link.Reader)
		common.Interrupt(link.Writer)
		return
	}
	h.Handler.Dispatch(ctx, link)
}

func newNativePrototype(d *DefaultDispatcher) (*nativePrototype, error) {
	p := &nativePrototype{DefaultDispatcher: d}
	router := d.router
	if router != nil {
		router = businessRouter{router}
	}
	return p, p.delegate.Init(&native.Config{}, guardedOutbounds{d.ohm}, router, localStatsOnly{d.policy}, d.stats)
}

// 适配锁定版本 WrapLink 的 nativeReader，保留管道的超时和中断，防止二次包装。
type localReader struct {
	buf.TimeoutReader
	raw buf.Reader
}

func (r *localReader) Interrupt() { common.Interrupt(r.raw) }
func (*localReader) SetUplinkCounter(c stats.Counter) {
	if c != nil {
		panic("duplicate user uplink accounting")
	}
}

func (p *nativePrototype) route(ctx context.Context, dest net.Destination, link *transport.Link) error {
	if ctx.Err() != nil {
		common.Interrupt(link.Reader)
		common.Interrupt(link.Writer)
		return ctx.Err()
	}
	if original := log.AccessMessageFromContext(ctx); original != nil {
		msg := *original
		msg.Email = format.UserTagFromEmail(msg.Email)
		ctx = log.ContextWithAccessMessage(ctx, &msg)
	}
	return p.delegate.DispatchLink(ctx, dest, link)
}

func (p *nativePrototype) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	if !dest.IsValid() {
		panic("invalid destination")
	}
	in, out, binding, err := p.getLink(ctx)
	if err != nil {
		return nil, err
	}
	up, down := out.Reader, in.Reader
	ctx, release := bindLink(binding, ctx, func() { common.Interrupt(up); common.Interrupt(down) })
	out.Reader = &localReader{up.(buf.TimeoutReader), up}
	go func() {
		if binding != nil {
			defer binding.Finish()
		}
		defer release()
		_ = p.route(ctx, dest, out)
	}()
	return in, nil
}

func (p *nativePrototype) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	if !dest.IsValid() {
		return errors.New("invalid destination")
	}
	in := session.InboundFromContext(ctx)
	if in != nil && in.User != nil && in.User.Email != "" {
		a, err := p.trackLink(in)
		if err != nil {
			common.Close(link.Writer)
			common.Interrupt(link.Reader)
			return err
		}
		var release func()
		defer a.Finish()
		ctx, release = bindLink(a, ctx, streamInterrupt(in, link.Reader, link.Writer))
		defer release()
		if a.Bucket != nil {
			in.CanSpliceCopy = 3
			link.Writer = rate.NewRateLimitWriter(a.Registration, link.Writer, a.Bucket)
		}
		raw := link.Reader
		link.Reader = &localReader{&CounterReader{Reader: &buf.TimeoutWrapperReader{Reader: raw}, Counter: &a.Storage.UpCounter}, raw}
		link.Writer = &native.SizeStatWriter{Writer: link.Writer, Counter: &counter.XrayTrafficCounter{V: &a.Storage.DownCounter}}
	}
	return p.route(ctx, dest, link)
}
