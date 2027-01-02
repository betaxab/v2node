package panel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"

	"encoding/json/jsontext"
	"encoding/json/v2"

	"github.com/vmihailenco/msgpack/v5"
)

type OnlineUser struct {
	UID int
	IP  string
}

type UserInfo struct {
	Id          int    `json:"id" msgpack:"id"`
	Uuid        string `json:"uuid" msgpack:"uuid"`
	SpeedLimit  int    `json:"speed_limit" msgpack:"speed_limit"`
	DeviceLimit int    `json:"device_limit" msgpack:"device_limit"`
}

type UserListBody struct {
	ETag  string     `json:"-" msgpack:"-"`
	Users []UserInfo `json:"users" msgpack:"users"`
}

type AliveMap struct {
	Alive map[int]int `json:"alive"`
}

// GetUserList 获取完整列表。需要条件请求的调用方通过 FetchUserList 传入已生效版本。
func (c *Client) GetUserList(ctx context.Context) ([]UserInfo, error) {
	list, err := c.FetchUserList(ctx, "")
	if err != nil {
		return nil, err
	}
	return list.Users, nil
}

// FetchUserList 仅在 304 时返回 nil。版本由调用方在整批应用成功后保存。
func (c *Client) FetchUserList(ctx context.Context, etag string) (*UserListBody, error) {
	const path = "/api/v1/server/UniProxy/user"
	req := c.client.R().
		SetContext(ctx).
		SetHeader("X-Response-Format", "msgpack").
		SetDoNotParseResponse(true)
	if etag != "" {
		req.SetHeader("If-None-Match", etag)
	}
	r, err := req.Get(path)
	if err != nil {
		return nil, requestError(err)
	}
	if r == nil || r.RawResponse == nil {
		return nil, errors.New("missing user list response")
	}
	defer r.RawResponse.Body.Close()
	if r.StatusCode() == http.StatusNotModified && etag != "" {
		return nil, nil
	}
	if r.StatusCode() != http.StatusOK {
		return nil, fmt.Errorf("user list returned HTTP %d", r.StatusCode())
	}

	var list UserListBody
	if strings.Contains(r.Header().Get("Content-Type"), "application/x-msgpack") {
		err = decodeUserMessagePack(r.RawResponse.Body, &list)
	} else {
		err = json.UnmarshalRead(r.RawResponse.Body, &list)
	}
	if err != nil {
		return nil, fmt.Errorf("decode user list: %w", err)
	}
	if list.Users == nil {
		return nil, errors.New("missing or null users array")
	}
	seen := make(map[string]struct{}, len(list.Users))
	for i, u := range list.Users {
		if u.Id <= 0 || strings.TrimSpace(u.Uuid) == "" {
			return nil, fmt.Errorf("invalid user at index %d", i)
		}
		if _, ok := seen[u.Uuid]; ok {
			return nil, fmt.Errorf("duplicate user UUID at index %d", i)
		}
		seen[u.Uuid] = struct{}{}
	}
	list.ETag = r.Header().Get("ETag")
	return &list, nil
}

// 空列表会注销全部用户，必须确认根对象中只有一个 users 字段，且响应完整。
func decodeUserMessagePack(body io.Reader, list *UserListBody) error {
	dec := msgpack.NewDecoder(body)
	n, err := dec.DecodeMapLen()
	if err != nil {
		return err
	}
	for range n {
		key, err := dec.DecodeString()
		if err != nil {
			return err
		}
		if key != "users" {
			if err := dec.Skip(); err != nil {
				return err
			}
			continue
		}
		if list.Users != nil {
			return errors.New("duplicate users field")
		}
		if err := dec.Decode(&list.Users); err != nil {
			return err
		}
		if list.Users == nil {
			return errors.New("null users array")
		}
	}
	if _, err := dec.PeekCode(); err != io.EOF {
		if err != nil {
			return err
		}
		return errors.New("trailing data after user list")
	}
	return nil
}

// 默认解码会把 null 转成 0，不能据此解除已有设备限制。
var rejectNullCount = json.WithUnmarshalers(json.UnmarshalFromFunc(func(dec *jsontext.Decoder, _ *int) error {
	if dec.PeekKind() == 'n' {
		return errors.New("null device count")
	}
	return errors.ErrUnsupported // 其余值沿用标准整数解码。
}))

// GetUserAlive 只在收到有效快照时返回非 nil 映射。失败时由节点保留上次结果。
func (c *Client) GetUserAlive(ctx context.Context) (map[int]int, error) {
	const path = "/api/v1/server/UniProxy/alivelist"
	r, err := c.client.R().SetContext(ctx).Get(path)
	if err != nil {
		return nil, requestError(err)
	}
	if r.StatusCode() != http.StatusOK {
		return nil, fmt.Errorf("online list returned HTTP %d", r.StatusCode())
	}
	var snapshot AliveMap
	if json.Unmarshal(r.Body(), &snapshot, rejectNullCount) != nil || snapshot.Alive == nil {
		return nil, errors.New("invalid online list response")
	}
	for uid, count := range snapshot.Alive {
		if uid <= 0 || count < 0 {
			return nil, errors.New("invalid online user or device count")
		}
	}
	return snapshot.Alive, nil
}

type UserTraffic struct {
	UID      int
	Upload   int64
	Download int64
}

// ErrTrafficUnsent 仅表示能确认本次请求未发出，其他错误不能安全补报。
var ErrTrafficUnsent = errors.New("traffic request not sent")

func (c *Client) ReportUserTraffic(ctx context.Context, userTraffic []UserTraffic) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrTrafficUnsent, err)
	}
	data := make(map[int][2]int64, len(userTraffic))
	for _, row := range userTraffic {
		data[row.UID] = [2]int64{row.Upload, row.Download}
	}
	// 标准 Transport 在写请求前通知 GotConn。获得连接后即使只收到 EOF，
	// 也无法排除面板已接收流量。没有追踪保证的自定义传输同样保守处理。
	var connected atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	})
	const path = "/api/v1/server/UniProxy/push"
	r, err := c.traffic.R().
		SetContext(ctx).
		SetBody(data).
		SetResponseBodyLimit(4096).
		Post(path)
	if err != nil {
		_, standard := c.traffic.GetClient().Transport.(*http.Transport)
		if standard && !connected.Load() && (r == nil || r.RawResponse == nil) {
			return fmt.Errorf("%w: %w", ErrTrafficUnsent, requestError(err))
		}
		return requestError(err)
	}
	return checkReportAck("traffic push", r.StatusCode(), r.Body())
}

func (c *Client) ReportNodeOnlineUsers(ctx context.Context, data *map[int][]string) error {
	const path = "/api/v1/server/UniProxy/alive"
	r, err := c.client.R().
		SetContext(ctx).
		SetBody(data).
		SetResponseBodyLimit(4096).
		Post(path)
	if err != nil {
		return requestError(err)
	}
	return checkReportAck("online report", r.StatusCode(), r.Body())
}

// 两个上报接口的确认格式相同，重试策略仍由各自的 HTTP 客户端控制。
func checkReportAck(name string, status int, body []byte) error {
	if status != http.StatusOK {
		return fmt.Errorf("%s returned HTTP %d", name, status)
	}
	var ack struct {
		Data bool `json:"data"`
	}
	if json.Unmarshal(body, &ack) != nil || !ack.Data {
		return fmt.Errorf("%s missing data=true confirmation", name)
	}
	return nil
}
