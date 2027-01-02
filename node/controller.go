package node

import (
	"context"
	"fmt"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/task"
	"github.com/wyx2685/v2node/conf"
	"github.com/wyx2685/v2node/core"
	"github.com/wyx2685/v2node/limiter"
)

type Controller struct {
	server                  *core.V2Core
	apiClient               *panel.Client
	tag                     string
	limiter                 *limiter.Limiter
	userList                []panel.UserInfo
	userETag                string
	conf                    *conf.NodeConfig
	info                    *panel.NodeInfo
	reportMu                sync.Mutex
	pendingTraffic          []panel.UserTraffic
	nodeInfoMonitorPeriodic *task.Task
	userReportPeriodic      *task.Task
	renewCertPeriodic       *task.Task
}

// NewController return a Node controller with default parameters.
func NewController(api *panel.Client, conf *conf.NodeConfig, info *panel.NodeInfo) *Controller {
	controller := &Controller{
		apiClient: api,
		info:      info,
		conf:      conf,
	}
	return controller
}

// Start implement the Start() function of the service interface
func (c *Controller) Start(x *core.V2Core) error {
	// Init Core
	c.server = x
	var err error
	// First fetch Node Info
	node := c.info
	if node == nil {
		c.info, err = c.apiClient.GetNodeInfo(context.Background())
		if err != nil {
			return fmt.Errorf("get node info error: %s", err)
		}
		node = c.info
	}
	// Update user
	list, err := c.apiClient.FetchUserList(context.Background(), "")
	if err != nil {
		return fmt.Errorf("get user list error: %s", err)
	}
	c.tag = node.Tag
	alive, err := c.apiClient.GetUserAlive(context.Background())
	if err != nil {
		log.WithField("tag", c.tag).WithError(err).Warn("Online list unavailable at startup, using local device limits")
	}
	received := time.Now()

	if node.Security == panel.Tls {
		err = c.requestCert()
		if err != nil {
			return fmt.Errorf("request cert error: %s", err)
		}
	}
	// Add new tag
	err = c.server.AddNode(c.tag, node)
	if err != nil {
		return fmt.Errorf("add new node error: %s", err)
	}
	c.limiter = c.server.InitLimiter(c.tag, node.Type, len(list.Users), nil)
	c.updateAliveList(alive, received)
	added, err := c.server.AddUsers(&core.AddUsersParams{
		Tag:      c.tag,
		Users:    list.Users,
		NodeInfo: node,
	})
	if err != nil {
		return fmt.Errorf("add users error: %s", err)
	}
	c.userList, c.userETag = list.Users, list.ETag
	log.WithField("tag", c.tag).Infof("Added %d new users", added)
	c.info = node
	c.startTasks(node)
	return nil
}

// 先停止后台任务，再移除入站并结算。面板失败不能阻止内核关闭或重载。
func (c *Controller) Close() error {
	if c.limiter == nil {
		return nil
	}
	// 从停止任务前开始计时，在途上报和最终结算共用同一个截止时间。
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if c.nodeInfoMonitorPeriodic != nil {
		c.nodeInfoMonitorPeriodic.Close()
	}
	if c.userReportPeriodic != nil {
		c.userReportPeriodic.Close()
	}
	if c.renewCertPeriodic != nil {
		c.renewCertPeriodic.Close()
	}
	if c.nodeInfoMonitorPeriodic != nil {
		c.nodeInfoMonitorPeriodic.Wait()
	}
	if c.userReportPeriodic != nil {
		c.userReportPeriodic.Wait()
	}
	err := c.server.DelNode(c.tag)
	c.flushTraffic(ctx)
	if err != nil {
		return fmt.Errorf("del node %s: %w", c.tag, err)
	}
	return nil
}
