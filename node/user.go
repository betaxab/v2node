package node

import (
	"context"
	"errors"

	log "github.com/sirupsen/logrus"
	panel "github.com/wyx2685/v2node/api/v2board"
)

func (c *Controller) reportUserTrafficTask(ctx context.Context) (err error) {
	var reportmin = 0
	var devicemin = 0
	if c.info.Common.BaseConfig != nil {
		reportmin = c.info.Common.BaseConfig.NodeReportMinTraffic
		devicemin = c.info.Common.BaseConfig.DeviceOnlineMinTraffic
	}
	userTraffic, _ := c.server.GetUserTrafficSlice(c.tag, reportmin)
	// 在面板请求前轮换快照，避免把等待响应期间的新连接计入上一轮。
	onlineDevice, deviceErr := c.limiter.OnlineDevices(int64(devicemin) * 1000)
	if len(userTraffic) > 0 {
		err = c.apiClient.ReportUserTraffic(ctx, userTraffic)
		if err != nil {
			log.WithFields(log.Fields{
				"tag": c.tag,
				"err": err,
			}).Info("Report user traffic failed")
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
		} else {
			log.WithField("tag", c.tag).Infof("Report %d users traffic", len(userTraffic))
			//log.WithField("tag", c.tag).Debugf("User traffic: %+v", userTraffic)
		}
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
			log.WithFields(log.Fields{"tag": c.tag, "err": err}).Info("Report online users failed")
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
		} else {
			log.WithField("tag", c.tag).Infof("Report %d online IPs for %d users", len(*onlineDevice), len(data))
		}
	}

	return nil
}

func compareUserList(old, new []panel.UserInfo) (deleted, added, modified []panel.UserInfo) {
	oldMap := make(map[string]panel.UserInfo, len(old))
	for _, u := range old {
		oldMap[u.Uuid] = u
	}

	for _, u := range new {
		// 同一 UUID 更换 UID 时保留旧记录，先结算原用户，再注册新用户。
		if o, ok := oldMap[u.Uuid]; !ok || o.Id != u.Id {
			added = append(added, u)
		} else {
			if o.SpeedLimit != u.SpeedLimit || o.DeviceLimit != u.DeviceLimit {
				modified = append(modified, u)
			}
			delete(oldMap, u.Uuid)
		}
	}

	for _, o := range oldMap {
		deleted = append(deleted, o)
	}

	return deleted, added, modified
}
