package stats

import (
	"context"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"

	handlerService "github.com/xtls/xray-core/app/proxyman/command"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/acdc-awa/xpanel-node/pkg/protocol"
)

type fakeXrayFull struct {
	handlerService.UnimplementedHandlerServiceServer

	mu            sync.Mutex
	users         map[string]map[string]protocol.User // tag -> email -> user
	removeErr     map[string]error                    // "tag/email" or "*" -> forced error
	addErr        map[string]error                    // "tag/email" or "tag/*" -> forced error
	alterCallCnt  int
	removeCallCnt int
}

func newFakeXrayFull() *fakeXrayFull {
	return &fakeXrayFull{
		users:     make(map[string]map[string]protocol.User),
		removeErr: make(map[string]error),
		addErr:    make(map[string]error),
	}
}

func (f *fakeXrayFull) seed(tag string, users ...protocol.User) {
	m := make(map[string]protocol.User, len(users))
	for _, u := range users {
		m[u.Email] = u
	}
	f.users[tag] = m
}

func (f *fakeXrayFull) AlterInbound(_ context.Context, req *handlerService.AlterInboundRequest) (*handlerService.AlterInboundResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.alterCallCnt++

	tag := req.Tag
	url := req.Operation.GetType()
	switch {
	case strings.HasSuffix(url, "AddUserOperation"):
		op := &handlerService.AddUserOperation{}
		if err := proto.Unmarshal(req.Operation.GetValue(), op); err != nil {
			return nil, err
		}
		email := op.User.GetEmail()
		if err := f.addErr[tag+"/"+email]; err != nil {
			return nil, err
		}
		if err := f.addErr[tag+"/*"]; err != nil {
			return nil, err
		}
		if _, ok := f.users[tag]; !ok {
			return nil, status.Errorf(codes.Unknown, "app/proxyman/inbound: handler not found: %s", tag)
		}
		if _, ok := f.users[tag][email]; ok {
			return nil, status.Errorf(codes.Unknown, "proxy/vless: User %s already exists.", email)
		}
		f.users[tag][email] = protocol.User{Email: email, Level: op.User.GetLevel()}
		return &handlerService.AlterInboundResponse{}, nil

	case strings.HasSuffix(url, "RemoveUserOperation"):
		f.removeCallCnt++
		op := &handlerService.RemoveUserOperation{}
		if err := proto.Unmarshal(req.Operation.GetValue(), op); err != nil {
			return nil, err
		}
		email := op.GetEmail()
		if err := f.removeErr[tag+"/"+email]; err != nil {
			return nil, err
		}
		if err := f.removeErr["*"]; err != nil {
			return nil, err
		}
		if _, ok := f.users[tag]; !ok {
			return nil, status.Errorf(codes.Unknown, "app/proxyman/inbound: handler not found: %s", tag)
		}
		if _, ok := f.users[tag][email]; !ok {
			return nil, status.Errorf(codes.Unknown, "proxy/vless: User %s not found.", email)
		}
		delete(f.users[tag], email)
		return &handlerService.AlterInboundResponse{}, nil
	}
	return nil, status.Errorf(codes.InvalidArgument, "unexpected op: %s", url)
}

func startFakeXrayFull(t *testing.T, f *fakeXrayFull) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	handlerService.RegisterHandlerServiceServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// TestSyncUsersRemoveErrorKeepsCacheAndResetsConn 验证 RemoveUser 在非 "not found" 错误
// （Unavailable / handler not found / 超时）下：
// 1. 保留 currentUsers 中的条目；
// 2. 重置 gRPC 连接（c.conn / c.handler 置 nil）并返回 error；
// 3. 故障恢复后下一次 SyncUsers 重连成功并摘除用户；
// 4. 改 UUID/Flow 时的先删失败同样保留旧用户且不调用 AddUser。
func TestSyncUsersRemoveErrorKeepsCacheAndResetsConn(t *testing.T) {
	ctx := context.Background()

	t.Run("Unavailable保留单用户缓存并重置连接且恢复后可重试成功", func(t *testing.T) {
		f := newFakeXrayFull()
		f.seed("in-A", testUser("u1.i1@panel.local"), testUser("u2.i1@panel.local"))
		f.removeErr["in-A/u2.i1@panel.local"] = status.Error(codes.Unavailable, "connection broken")

		c := New(startFakeXrayFull(t, f))
		if err := c.SeedUsers([]byte(`{"inbounds":[{"tag":"in-A","protocol":"vless","settings":{"clients":[
			{"id":"11111111-1111-1111-1111-111111111111","email":"u1.i1@panel.local"},
			{"id":"11111111-1111-1111-1111-111111111111","email":"u2.i1@panel.local"}
		]}}]}`)); err != nil {
			t.Fatal(err)
		}

		// 第一次同步：移除 u2 失败
		err := c.SyncUsers(ctx, map[string][]protocol.User{
			"in-A": {testUser("u1.i1@panel.local")},
		})
		if err == nil {
			t.Fatal("RemoveUser 返回 Unavailable 时 SyncUsers 必须报错")
		}
		if _, ok := c.currentUsers["in-A"]["u2.i1@panel.local"]; !ok {
			t.Fatal("RemoveUser 失败后不得删除 currentUsers 中的 u2")
		}
		if c.conn != nil || c.handler != nil {
			t.Fatal("RemoveUser 失败后必须重置 gRPC 连接")
		}

		// 故障恢复后再次同步：应重连并成功摘掉 u2
		f.mu.Lock()
		delete(f.removeErr, "in-A/u2.i1@panel.local")
		f.mu.Unlock()

		if err := c.SyncUsers(ctx, map[string][]protocol.User{
			"in-A": {testUser("u1.i1@panel.local")},
		}); err != nil {
			t.Fatalf("恢复后 SyncUsers 失败: %v", err)
		}
		if _, ok := c.currentUsers["in-A"]["u2.i1@panel.local"]; ok {
			t.Fatal("恢复后 u2 应从 currentUsers 移除")
		}
		if _, ok := f.users["in-A"]["u2.i1@panel.local"]; ok {
			t.Fatal("恢复后 xray 中 u2 应被摘掉")
		}
	})

	t.Run("handler_not_found不得误判为not_found", func(t *testing.T) {
		f := newFakeXrayFull()
		f.seed("in-A", testUser("u1.i1@panel.local"))
		// 模拟 xray 里没有 old-tag（handler not found），但缓存里有 old-tag
		c := New(startFakeXrayFull(t, f))
		c.currentUsers = map[string]map[string]protocol.User{
			"in-A":    {"u1.i1@panel.local": testUser("u1.i1@panel.local")},
			"old-tag": {"u9.i2@panel.local": testUser("u9.i2@panel.local")},
		}

		err := c.SyncUsers(ctx, map[string][]protocol.User{
			"in-A": {testUser("u1.i1@panel.local")},
		})
		if err == nil {
			t.Fatal("handler not found 必须返回错误，不得当成用户 not found")
		}
		if _, ok := c.currentUsers["old-tag"]["u9.i2@panel.local"]; !ok {
			t.Fatal("handler not found 时必须保留 old-tag 缓存等待下次重试")
		}
		if c.conn != nil || c.handler != nil {
			t.Fatal("handler not found 时必须重置 gRPC 连接")
		}
	})

	t.Run("明确用户not_found允许清理缓存", func(t *testing.T) {
		f := newFakeXrayFull()
		f.seed("in-A", testUser("u1.i1@panel.local")) // xray 里没有 u2
		c := New(startFakeXrayFull(t, f))
		c.currentUsers = map[string]map[string]protocol.User{
			"in-A": {
				"u1.i1@panel.local": testUser("u1.i1@panel.local"),
				"u2.i1@panel.local": testUser("u2.i1@panel.local"),
			},
		}

		if err := c.SyncUsers(ctx, map[string][]protocol.User{
			"in-A": {testUser("u1.i1@panel.local")},
		}); err != nil {
			t.Fatalf("用户已不存在（not found）应视为跳过成功: %v", err)
		}
		if _, ok := c.currentUsers["in-A"]["u2.i1@panel.local"]; ok {
			t.Fatal("not found 后应清理 currentUsers 中的 u2")
		}
	})

	t.Run("改UUID先删失败保留旧用户且不调用AddUser", func(t *testing.T) {
		f := newFakeXrayFull()
		oldU := protocol.User{Email: "u1.i1@panel.local", UUID: "uuid-old"}
		f.seed("in-A", oldU)
		f.removeErr["in-A/u1.i1@panel.local"] = status.Error(codes.DeadlineExceeded, "timeout")

		c := New(startFakeXrayFull(t, f))
		c.currentUsers = map[string]map[string]protocol.User{
			"in-A": {"u1.i1@panel.local": oldU},
		}

		err := c.SyncUsers(ctx, map[string][]protocol.User{
			"in-A": {{Email: "u1.i1@panel.local", UUID: "uuid-new"}},
		})
		if err == nil {
			t.Fatal("改 UUID 先删失败必须返回 error")
		}
		if got := c.currentUsers["in-A"]["u1.i1@panel.local"].UUID; got != "uuid-old" {
			t.Fatalf("先删失败应保留旧用户 UUID=uuid-old，实际 %q", got)
		}
		if f.alterCallCnt != 1 {
			t.Fatalf("先删失败后不得继续调用 AddUser，AlterInbound 总调用次数=%d，want 1", f.alterCallCnt)
		}
		if c.conn != nil {
			t.Fatal("先删失败后应重置 gRPC 连接")
		}
	})
}

// TestSyncUsersAddFailureDoesNotBlockRemoval 验证单 tag AddUserOperation 失败时：
// 1. 不中断后续 tag 的移除分支；
// 2. 不中断旧 tag 清理；
// 3. SyncUsers 仍返回包含添加失败的聚合错误。
func TestSyncUsersAddFailureDoesNotBlockRemoval(t *testing.T) {
	ctx := context.Background()
	f := newFakeXrayFull()
	f.seed("in-A", testUser("u1.i1@panel.local"))
	f.seed("in-B", testUser("u1.i2@panel.local"), testUser("u2.i2@panel.local"))
	f.seed("in-old", testUser("u3.i3@panel.local"))
	// 让 in-A 的 AddUser 必然失败
	f.addErr["in-A/*"] = status.Error(codes.Unknown, "app/proxyman/inbound: handler not found: in-A")

	c := New(startFakeXrayFull(t, f))
	c.currentUsers = map[string]map[string]protocol.User{
		"in-A":   {"u1.i1@panel.local": testUser("u1.i1@panel.local")},
		"in-B":   {"u1.i2@panel.local": testUser("u1.i2@panel.local"), "u2.i2@panel.local": testUser("u2.i2@panel.local")},
		"in-old": {"u3.i3@panel.local": testUser("u3.i3@panel.local")},
	}

	// in-A 新增 u4（会失败）；in-B 摘除超量用户 u2；in-old 整 tag 清理摘除 u3
	err := c.SyncUsers(ctx, map[string][]protocol.User{
		"in-A": {testUser("u1.i1@panel.local"), testUser("u4.i1@panel.local")},
		"in-B": {testUser("u1.i2@panel.local")},
	})
	if err == nil {
		t.Fatal("in-A 添加失败时 SyncUsers 应返回错误")
	}
	if _, ok := f.users["in-B"]["u2.i2@panel.local"]; ok {
		t.Fatal("in-A AddUser 失败绝不能阻塞 in-B 摘除超量用户 u2")
	}
	if _, ok := f.users["in-old"]["u3.i3@panel.local"]; ok {
		t.Fatal("in-A AddUser 失败绝不能阻塞旧 tag in-old 清理 u3")
	}
	if _, ok := c.currentUsers["in-B"]["u2.i2@panel.local"]; ok {
		t.Fatal("u2 应已从 currentUsers 删除")
	}
	if _, ok := c.currentUsers["in-old"]; ok {
		t.Fatal("in-old 应已从 currentUsers 删除")
	}
}

type mockHandlerOnly struct {
	handlerService.HandlerServiceClient
	removed []string
}

func (m *mockHandlerOnly) AlterInbound(_ context.Context, req *handlerService.AlterInboundRequest, _ ...grpc.CallOption) (*handlerService.AlterInboundResponse, error) {
	if strings.HasSuffix(req.Operation.GetType(), "RemoveUserOperation") {
		op := &handlerService.RemoveUserOperation{}
		_ = proto.Unmarshal(req.Operation.GetValue(), op)
		m.removed = append(m.removed, req.Tag+"/"+op.GetEmail())
	}
	return &handlerService.AlterInboundResponse{}, nil
}

// TestSyncUsersWithMockHandler 确保仅注入 mock handler 时正常工作。
func TestSyncUsersWithMockHandler(t *testing.T) {
	mh := &mockHandlerOnly{}
	c := New("127.0.0.1:0")
	c.handler = mh
	c.currentUsers = map[string]map[string]protocol.User{
		"in-A": {"u1.i1@panel.local": testUser("u1.i1@panel.local"), "u2.i1@panel.local": testUser("u2.i1@panel.local")},
	}
	if err := c.SyncUsers(context.Background(), map[string][]protocol.User{
		"in-A": {testUser("u1.i1@panel.local")},
	}); err != nil {
		t.Fatalf("mock handler 下不应报错: %v", err)
	}
	if !reflect.DeepEqual(mh.removed, []string{"in-A/u2.i1@panel.local"}) {
		t.Fatalf("应正常移除 u2，实际 %v", mh.removed)
	}
}
