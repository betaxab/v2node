package core

import (
	"context"
	"testing"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/wyx2685/v2node/common/format"
	"github.com/wyx2685/v2node/core/app/dispatcher"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/proxy"
)

func TestShadowTLSAddUsersUsesOriginalTagUserManager(t *testing.T) {
	const tag = "shadowtls-node"
	user := panel.UserInfo{Id: 1001, Uuid: "11111111-1111-1111-1111-111111111111"}
	expectedEmail := format.UserTag(tag, user.Uuid)
	manager := newFakeUserManager()
	restore := installUserManagerSeam(t, func(v *V2Core, requestedTag string) (proxy.UserManager, error) {
		if requestedTag != tag {
			t.Fatalf("GetUserManager tag = %q, want %q", requestedTag, tag)
		}
		return manager, nil
	})
	defer restore()

	v := newUserLifecycleTestCore()
	added, err := v.AddUsers(&AddUsersParams{
		Tag:      tag,
		Users:    []panel.UserInfo{user},
		NodeInfo: shadowTLSUserNodeInfo(),
	})
	if err != nil {
		t.Fatalf("AddUsers() error = %v", err)
	}
	if added != 1 {
		t.Fatalf("AddUsers() added = %d, want 1", added)
	}
	if len(manager.added) != 1 || manager.added[0] != format.RegistrationEmail(expectedEmail, 1) {
		t.Fatalf("added users = %v, want [%s]", manager.added, format.RegistrationEmail(expectedEmail, 1))
	}
	if _, uid, ok := v.dispatcher.Node(tag).Registration(expectedEmail); !ok || uid != user.Id {
		t.Fatalf("registration[%q] = %d, want %d", expectedEmail, uid, user.Id)
	}
}

func TestShadowTLSDelUsersUsesOriginalTagAndDeletesCounters(t *testing.T) {
	const tag = "shadowtls-node"
	user := panel.UserInfo{Id: 1002, Uuid: "22222222-2222-2222-2222-222222222222"}
	expectedEmail := format.UserTag(tag, user.Uuid)
	manager := newFakeUserManager()
	restore := installUserManagerSeam(t, func(v *V2Core, requestedTag string) (proxy.UserManager, error) {
		if requestedTag != tag {
			t.Fatalf("GetUserManager tag = %q, want %q", requestedTag, tag)
		}
		return manager, nil
	})
	defer restore()

	v := newUserLifecycleTestCore()
	if _, err := v.AddUsers(&AddUsersParams{Tag: tag, Users: []panel.UserInfo{user}, NodeInfo: shadowTLSUserNodeInfo()}); err != nil {
		t.Fatal(err)
	}
	tc := &v.dispatcher.Node(tag).Traffic
	tc.Tx(expectedEmail, 1234)
	tc.Rx(expectedEmail, 5678)

	if err := v.DelUsers([]panel.UserInfo{user}, tag, shadowTLSUserNodeInfo()); err != nil {
		t.Fatalf("DelUsers() error = %v", err)
	}
	if len(manager.removed) != 1 || manager.removed[0] != manager.added[0] {
		t.Fatalf("removed users = %v, want [%s]", manager.removed, manager.added[0])
	}
	if _, _, ok := v.dispatcher.Node(tag).Registration(expectedEmail); ok {
		t.Fatalf("registration still contains %q", expectedEmail)
	}
	if _, ok := tc.Counters.Load(expectedEmail); ok {
		t.Fatalf("traffic counter still contains %q", expectedEmail)
	}
}

func TestShadowTLSGetUserTrafficSliceUsesOriginalTagCounters(t *testing.T) {
	const tag = "shadowtls-node"
	user := panel.UserInfo{Id: 1003, Uuid: "33333333-3333-3333-3333-333333333333"}
	email := format.UserTag(tag, user.Uuid)
	unknownEmail := format.UserTag(tag, "unknown-user")
	v := newUserLifecycleTestCore()
	node := v.dispatcher.EnsureNode(tag, "shadowsocks", 1)
	if err := node.RegisterUser(format.RegistrationEmail(email, 1), user); err != nil {
		t.Fatal(err)
	}
	tc := &v.dispatcher.Node(tag).Traffic
	tc.Tx(email, 2000)
	tc.Rx(email, 3000)
	tc.Tx(unknownEmail, 4000)

	traffic, err := v.GetUserTrafficSlice(tag, 1)
	if err != nil {
		t.Fatalf("GetUserTrafficSlice() error = %v", err)
	}
	if len(traffic) != 1 {
		t.Fatalf("traffic length = %d, want 1: %#v", len(traffic), traffic)
	}
	if traffic[0].UID != user.Id {
		t.Fatalf("traffic UID = %d, want %d", traffic[0].UID, user.Id)
	}
	if traffic[0].Upload != 2000 || traffic[0].Download != 3000 {
		t.Fatalf("traffic = upload %d download %d, want 2000/3000", traffic[0].Upload, traffic[0].Download)
	}
	if up := tc.GetUpCount(email); up != 0 {
		t.Fatalf("up counter after report = %d, want 0", up)
	}
	if down := tc.GetDownCount(email); down != 0 {
		t.Fatalf("down counter after report = %d, want 0", down)
	}
	if _, ok := tc.Counters.Load(unknownEmail); ok {
		t.Fatalf("unknown traffic counter still contains %q", unknownEmail)
	}
}

func newUserLifecycleTestCore() *V2Core {
	v := New(nil)
	v.dispatcher = &dispatcher.DefaultDispatcher{}
	return v
}

func shadowTLSUserNodeInfo() *panel.NodeInfo {
	return &panel.NodeInfo{
		Type:     "shadowsocks",
		Security: panel.ShadowTLS,
		Common: &panel.CommonNode{
			Protocol: "shadowsocks",
			Cipher:   "aes-128-gcm",
		},
	}
}

func installUserManagerSeam(
	t *testing.T,
	getter func(*V2Core, string) (proxy.UserManager, error),
) func() {
	t.Helper()
	original := getUserManagerForCore
	getUserManagerForCore = getter
	return func() {
		getUserManagerForCore = original
	}
}

type fakeUserManager struct {
	users   map[string]*protocol.MemoryUser
	added   []string
	removed []string
}

func newFakeUserManager() *fakeUserManager {
	return &fakeUserManager{users: make(map[string]*protocol.MemoryUser)}
}

func (m *fakeUserManager) AddUser(_ context.Context, user *protocol.MemoryUser) error {
	m.added = append(m.added, user.Email)
	m.users[user.Email] = user
	return nil
}

func (m *fakeUserManager) RemoveUser(_ context.Context, email string) error {
	m.removed = append(m.removed, email)
	delete(m.users, email)
	return nil
}

func (m *fakeUserManager) GetUser(_ context.Context, email string) *protocol.MemoryUser {
	return m.users[email]
}

func (m *fakeUserManager) GetUsers(context.Context) []*protocol.MemoryUser {
	users := make([]*protocol.MemoryUser, 0, len(m.users))
	for _, user := range m.users {
		users = append(users, user)
	}
	return users
}

func (m *fakeUserManager) GetUsersCount(context.Context) int64 {
	return int64(len(m.users))
}

func TestRegistrationAcrossProtocols(t *testing.T) {
	const tag = "test|reg:node"
	user := panel.UserInfo{Id: 42, Uuid: "11111111-1111-4111-8111-111111111111"}
	key := format.UserTag(tag, user.Uuid)
	for _, kind := range []string{"vmess", "vless", "trojan", "shadowsocks", "hysteria2", "tuic", "anytls"} {
		t.Run(kind, func(t *testing.T) {
			manager := newFakeUserManager()
			defer installUserManagerSeam(t, func(*V2Core, string) (proxy.UserManager, error) { return manager, nil })()
			v := newUserLifecycleTestCore()
			info := &panel.NodeInfo{Type: kind, Common: &panel.CommonNode{Cipher: "aes-128-gcm"}}
			params := &AddUsersParams{Tag: tag, Users: []panel.UserInfo{user}, NodeInfo: info}
			for i := 0; i < 2; i++ {
				if _, err := v.AddUsers(params); err != nil {
					t.Fatal(err)
				}
				email, uid, ok := v.dispatcher.Node(tag).Registration(key)
				if !ok || manager.users[email] == nil || format.UserTagFromEmail(email) != key || uid != user.Id {
					t.Fatalf("incorrect registration %q", email)
				}
				if i == 1 && manager.added[0] == email {
					t.Fatal("registration reused after removal")
				}
				if _, err := v.AddUsers(params); err == nil {
					t.Fatal("duplicate registration accepted")
				}
				if err := v.DelUsers(params.Users, tag, info); err != nil {
					t.Fatal(err)
				}
				if _, _, ok := v.dispatcher.Node(tag).Registration(key); ok || len(manager.users) != 0 || manager.removed[i] != email {
					t.Fatal("stale registration after removal")
				}
			}
		})
	}
}

func TestClosedNodeRollsBackInboundRegistration(t *testing.T) {
	v := newUserLifecycleTestCore()
	manager := newFakeUserManager()
	defer installUserManagerSeam(t, func(*V2Core, string) (proxy.UserManager, error) { return manager, nil })()
	v.InitLimiter("node", "hysteria2", 1, nil).Close()
	_, err := v.AddUsers(&AddUsersParams{
		Tag: "node", Users: []panel.UserInfo{{Id: 1, Uuid: "one"}}, NodeInfo: &panel.NodeInfo{Type: "hysteria2"},
	})
	if err == nil || len(manager.users) != 0 || len(manager.removed) != 1 || manager.removed[0] != manager.added[0] {
		t.Fatalf("inbound registration left behind on a closed node: %v, %+v", err, manager)
	}
}

type failSecondAdd struct {
	*fakeUserManager
	failed bool
}

func (m *failSecondAdd) AddUser(ctx context.Context, user *protocol.MemoryUser) error {
	if len(m.users) == 1 && !m.failed {
		m.failed = true
		return context.DeadlineExceeded
	}
	return m.fakeUserManager.AddUser(ctx, user)
}

func TestAddUsersReportsRegisteredPrefix(t *testing.T) {
	v := newUserLifecycleTestCore()
	m := &failSecondAdd{fakeUserManager: newFakeUserManager()}
	defer installUserManagerSeam(t, func(*V2Core, string) (proxy.UserManager, error) { return m, nil })()
	p := &AddUsersParams{Tag: "a", NodeInfo: &panel.NodeInfo{Type: "trojan"}, Users: []panel.UserInfo{{Id: 1, Uuid: "first"}, {Id: 2, Uuid: "second"}}}
	n, err := v.AddUsers(p)
	if err == nil || n != 1 || len(m.users) != 1 {
		t.Fatalf("registered=%d err=%v users=%d", n, err, len(m.users))
	}
	p.Users = p.Users[n:]
	n, err = v.AddUsers(p)
	if err != nil || n != 1 || len(m.users) != 2 {
		t.Fatalf("retry registered=%d err=%v users=%d", n, err, len(m.users))
	}
}
