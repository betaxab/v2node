package node

import (
	"context"
	"errors"
	"time"

	log "github.com/sirupsen/logrus"
	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/task"
)

func (c *Controller) startTasks(node *panel.NodeInfo) {
	// fetch node info task
	c.nodeInfoMonitorPeriodic = &task.Task{
		Name:     "nodeInfoMonitor",
		Interval: node.PullInterval,
		Execute:  c.nodeInfoMonitor,
		ReloadCh: c.server.ReloadCh,
	}
	// fetch user list task
	c.userReportPeriodic = &task.Task{
		Name:      "reportUserTrafficTask",
		StopGrace: 2 * time.Second,
		Interval:  node.PushInterval,
		Execute:   c.reportUserTrafficTask,
		ReloadCh:  c.server.ReloadCh,
	}
	log.WithField("tag", c.tag).Info("Start monitor node status")
	// delay to start nodeInfoMonitor
	_ = c.nodeInfoMonitorPeriodic.Start(false)
	log.WithField("tag", c.tag).Info("Start report node status")
	_ = c.userReportPeriodic.Start(false)
	if node.Security == panel.Tls {
		switch c.info.Common.CertInfo.CertMode {
		case "none", "", "file", "self", "remote":
		default:
			c.renewCertPeriodic = &task.Task{
				Name:     "renewCertTask",
				Interval: time.Hour * 24,
				Execute:  c.renewCertTask,
				ReloadCh: c.server.ReloadCh,
			}
			log.WithField("tag", c.tag).Info("Start renew cert")
			// delay to start renewCert
			_ = c.renewCertPeriodic.Start(true)
		}
	}
}

func (c *Controller) nodeInfoMonitor(ctx context.Context) (err error) {
	// get node info
	newN, err := c.apiClient.GetNodeInfo(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		log.WithFields(log.Fields{
			"tag": c.tag,
			"err": err,
		}).Error("Get node info failed")
		return nil
	}
	if newN != nil {
		log.WithFields(log.Fields{
			"tag": c.tag,
		}).Error("Got new node info, reload")
		if c.server.ReloadCh != nil {
			select {
			case c.server.ReloadCh <- struct{}{}:
			default:
			}
		} else {
			log.Panic("Reload failed")
		}
		return nil
	}
	log.WithField("tag", c.tag).Debug("Node info no change")

	// get user info
	list, err := c.apiClient.FetchUserList(ctx, c.userETag)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		log.WithFields(log.Fields{
			"tag": c.tag,
			"err": err,
		}).Error("Get user list failed")
		return nil
	}
	// 在线数请求可能超时，先独立应用已经完整收到的用户列表。
	if list != nil {
		if err := c.applyUserList(c.server, list); err != nil {
			log.WithField("tag", c.tag).WithError(err).Error("Apply user list failed")
		}
	}
	alive, err := c.apiClient.GetUserAlive(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.WithField("tag", c.tag).WithError(err).Warn("Online list unavailable, snapshot not refreshed")
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return nil
	}
	c.updateAliveList(alive, time.Now())
	return nil
}

// 从成功接收快照起算，预留下次轮询间隔和面板在线 IP 缓存的 120 秒有效期。
// 启动时申请证书可能耗时较长，不能给已经过期的快照重新计时。
func (c *Controller) updateAliveList(alive map[int]int, received time.Time) {
	if alive == nil {
		return
	}
	if len(alive) == 0 {
		c.limiter.UpdateAliveList(nil)
		return
	}
	remaining := c.info.PullInterval + 2*time.Minute - time.Since(received)
	if remaining <= 0 {
		c.limiter.UpdateAliveList(nil)
		return
	}
	c.limiter.UpdateAliveListFor(alive, remaining)
}
