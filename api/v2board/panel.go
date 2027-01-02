package panel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"syscall"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/wyx2685/v2node/conf"
)

// Panel is the interface for different panel's api.

type Client struct {
	client           *resty.Client
	traffic          *resty.Client
	APIHost          string
	Token            string
	NodeId           int
	nodeEtag         string
	userEtag         string
	responseBodyHash string
	UserList         *UserListBody
	AliveMap         *AliveMap
}

func New(c *conf.NodeConfig) (*Client, error) {
	client := resty.New()
	// 共享连接池。流量 POST 没有幂等键，不能跟随重定向或沿用通用重试。
	hc := client.GetClient()
	traffic := resty.NewWithClient(&http.Client{
		Transport:     hc.Transport,
		Jar:           hc.Jar,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	})
	retryCount := conf.DefaultNodeRetryCount
	if c.RetryCount != nil {
		retryCount = *c.RetryCount
	}
	client.SetRetryCount(retryCount)
	traffic.SetRetryCount(0)
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = conf.DefaultNodeTimeout
	}
	for _, api := range []*resty.Client{client, traffic} {
		api.SetLogger(quietLogger{})
		api.SetTimeout(time.Duration(timeout) * time.Second)
		api.SetHeader("User-Agent", fmt.Sprintf("v2node go-resty/%s (https://github.com/go-resty/resty)", resty.Version))
		api.SetBaseURL(c.APIHost)
		api.SetQueryParams(map[string]string{
			"node_type": "v2node",
			"node_id":   strconv.Itoa(c.NodeID),
			"token":     c.Key,
		})
	}
	return &Client{
		client:   client,
		traffic:  traffic,
		Token:    c.Key,
		APIHost:  c.APIHost,
		NodeId:   c.NodeID,
		UserList: &UserListBody{},
		AliveMap: &AliveMap{},
	}, nil
}

// Resty 重试时会直接打印带 token 的 URL。由调用方统一记录脱敏后的错误。
type quietLogger struct{}

func (quietLogger) Errorf(string, ...any) {}
func (quietLogger) Warnf(string, ...any)  {}
func (quietLogger) Debugf(string, ...any) {}

func requestError(err error) error {
	if err == nil {
		return nil
	}
	// 只传递已知的错误常量。URL、服务端正文和嵌套错误都可能包含密钥。
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF, resty.ErrResponseBodyTooLarge} {
		if errors.Is(err, cause) {
			return cause
		}
	}
	if code, ok := errors.AsType[syscall.Errno](err); ok {
		return fmt.Errorf("panel request failed: %w", code)
	}
	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return errors.New("panel DNS lookup failed")
	}
	if e, ok := errors.AsType[*url.Error](err); ok {
		err = e.Err
	}
	return fmt.Errorf("panel request failed (%T)", err)
}
