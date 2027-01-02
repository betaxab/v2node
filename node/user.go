package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	log "github.com/sirupsen/logrus"
	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/core"
)

func (c *Controller) reportUserTrafficTask(ctx context.Context) error {
	// 定时任务超时时上轮请求可能还在退出，避免并发采集或重复发送同一批次。
	if !c.reportMu.TryLock() {
		return nil
	}
	defer c.reportMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	var reportmin = 0
	var devicemin = 0
	if c.info.Common.BaseConfig != nil {
		reportmin = c.info.Common.BaseConfig.NodeReportMinTraffic
		devicemin = c.info.Common.BaseConfig.DeviceOnlineMinTraffic
	}
	userTraffic := c.limiter.TakeTraffic(reportmin)
	// 在面板请求前轮换快照，避免把等待响应期间的新连接计入上一轮。
	onlineDevice, deviceErr := c.limiter.OnlineDevices(int64(devicemin) * 1000)
	c.pushTraffic(ctx, userTraffic, false)
	if err := ctx.Err(); err != nil {
		return err
	}

	if deviceErr != nil {
		log.WithFields(log.Fields{
			"tag": c.tag,
			"err": deviceErr,
		}).Info("Get online device failed")
	} else if len(*onlineDevice) > 0 {
		data := make(map[int][]string)
		for _, online := range *onlineDevice {
			data[online.UID] = append(data[online.UID], online.IP)
		}
		if err := c.apiClient.ReportNodeOnlineUsers(ctx, &data); err != nil {
			log.WithFields(log.Fields{"tag": c.tag, "err": err}).Warn("Report online users failed")
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
		} else {
			log.WithField("tag", c.tag).Infof("Report %d online IPs for %d users", len(*onlineDevice), len(data))
		}
	}

	return nil
}

// 调度器已停止准入。等待正在退出的处理器写入尾量，给 HTTP 请求预留时间。
func (c *Controller) flushTraffic(ctx context.Context) {
	c.reportMu.Lock()
	defer c.reportMu.Unlock()
	select {
	case <-c.limiter.Drained():
	case <-time.After(2 * time.Second):
		log.WithField("tag", c.tag).Warn("Dispatch still active, final traffic may be incomplete")
	case <-ctx.Done():
	}
	// 调度结束和预算耗尽可能同时发生，超时后不再提取或发送新批次。
	if ctx.Err() != nil {
		log.WithField("tag", c.tag).Error("Shutdown deadline reached before final traffic collection")
		return
	}
	c.pushTraffic(ctx, c.limiter.TakeTraffic(0), true)
}

// 调用方持有 reportMu。待补报量不写回活动计数器，避免影响在线阈值和同名重加的用户。
func (c *Controller) pushTraffic(ctx context.Context, batch []panel.UserTraffic, final bool) {
	if len(c.pendingTraffic) > 0 {
		batch = mergeTraffic(c.pendingTraffic, batch)
	}
	if len(batch) == 0 {
		return
	}
	err := c.apiClient.ReportUserTraffic(ctx, batch)
	c.pendingTraffic = nil
	entry := log.WithField("tag", c.tag)
	switch {
	case err == nil:
		entry.Infof("Report %d users traffic", len(batch))
	case errors.Is(err, panel.ErrTrafficUnsent):
		if final {
			entry.WithError(err).Errorf("Final traffic for %d users not sent, no further retry", len(batch))
			return
		}
		c.pendingTraffic = batch
		entry.WithError(err).Warnf("Traffic for %d users not sent, retained for next report", len(batch))
	default:
		entry.WithError(err).Errorf("Traffic for %d users unconfirmed, skipping replay to avoid duplicate billing", len(batch))
	}
}

// 各批次内 UID 已唯一，仅有待补报量和新流量时才需要额外索引。
func mergeTraffic(pending, fresh []panel.UserTraffic) []panel.UserTraffic {
	if len(fresh) == 0 {
		return pending
	}
	index := make(map[int]int, len(pending))
	for i, row := range pending {
		index[row.UID] = i
	}
	for _, row := range fresh {
		if i, ok := index[row.UID]; ok {
			pending[i].Upload += row.Upload
			pending[i].Download += row.Download
		} else {
			pending = append(pending, row)
		}
	}
	return pending
}

type userManager interface {
	DelUsers([]panel.UserInfo, string, *panel.NodeInfo) error
	AddUsers(*core.AddUsersParams) (int, error)
}

// 仅由串行轮询任务调用。失败后面板可能已经回滚到原版本，下一轮必须无条件拉取。
func (c *Controller) applyUserList(server userManager, list *panel.UserListBody) error {
	deleted, added, modified := compareUserList(c.userList, list.Users)
	c.userETag = ""
	if len(deleted) > 0 {
		if err := server.DelUsers(deleted, c.tag, c.info); err != nil {
			c.recordRemoved(deleted)
			return fmt.Errorf("delete users: %w", err)
		}
	}
	if len(added) > 0 {
		n, err := server.AddUsers(&core.AddUsersParams{Tag: c.tag, NodeInfo: c.info, Users: added})
		if err != nil {
			c.recordRemoved(deleted)
			c.userList = append(c.userList, added[:n]...)
			return fmt.Errorf("add users (%d/%d): %w", n, len(added), err)
		}
	}
	if len(modified) > 0 {
		c.limiter.UpdateLimits(c.tag, modified)
	}
	c.userList, c.userETag = list.Users, list.ETag
	log.WithField("tag", c.tag).Infof("%d user deleted, %d user added, %d user modified", len(deleted), len(added), len(modified))
	return nil
}

// 只在批量更新失败时核对实际移除的注册，保留尚未执行的删除和限速变更供下轮比较。
func (c *Controller) recordRemoved(deleted []panel.UserInfo) {
	if len(deleted) == 0 {
		return
	}
	removed := make(map[string]struct{}, len(deleted))
	for _, u := range deleted {
		_, uid, ok := c.limiter.Registration(format.UserTag(c.tag, u.Uuid))
		if !ok || uid != u.Id {
			removed[u.Uuid] = struct{}{}
		}
	}
	c.userList = slices.DeleteFunc(c.userList, func(u panel.UserInfo) bool {
		_, ok := removed[u.Uuid]
		return ok
	})
}

func compareUserList(old, new []panel.UserInfo) (deleted, added, modified []panel.UserInfo) {
	oldMap := make(map[string]int, len(old))
	for i, u := range old {
		oldMap[u.Uuid] = i
	}

	for _, u := range new {
		// 同一 UUID 更换 UID 时保留旧记录，先结算原用户，再注册新用户。
		if i, ok := oldMap[u.Uuid]; !ok || old[i].Id != u.Id {
			added = append(added, u)
		} else {
			if old[i].SpeedLimit != u.SpeedLimit || old[i].DeviceLimit != u.DeviceLimit {
				modified = append(modified, u)
			}
			delete(oldMap, u.Uuid)
		}
	}

	for _, i := range oldMap {
		deleted = append(deleted, old[i])
	}

	return deleted, added, modified
}
