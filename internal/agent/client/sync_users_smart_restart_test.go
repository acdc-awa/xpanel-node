package client

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	handlerService "github.com/xtls/xray-core/app/proxyman/command"
	statsService "github.com/xtls/xray-core/app/stats/command"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/acdc-awa/xpanel-node/internal/agent/stats"
	"github.com/acdc-awa/xpanel-node/internal/agent/xrayproc"
	"github.com/acdc-awa/xpanel-node/pkg/protocol"
)

type hotSyncFakeXray struct {
	handlerService.UnimplementedHandlerServiceServer
	statsService.UnimplementedStatsServiceServer

	mu         sync.Mutex
	online     []*statsService.UserStat
	removedOps []string
	getOnlineN int
}

func (f *hotSyncFakeXray) AlterInbound(_ context.Context, req *handlerService.AlterInboundRequest) (*handlerService.AlterInboundResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if strings.HasSuffix(req.Operation.GetType(), "RemoveUserOperation") {
		op := &handlerService.RemoveUserOperation{}
		_ = proto.Unmarshal(req.Operation.GetValue(), op)
		f.removedOps = append(f.removedOps, req.Tag+"/"+op.GetEmail())
	}
	return &handlerService.AlterInboundResponse{}, nil
}

func (f *hotSyncFakeXray) GetUsersStats(_ context.Context, _ *statsService.GetUsersStatsRequest) (*statsService.GetUsersStatsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getOnlineN++
	return &statsService.GetUsersStatsResponse{Users: f.online}, nil
}

func (f *hotSyncFakeXray) QueryStats(_ context.Context, _ *statsService.QueryStatsRequest) (*statsService.QueryStatsResponse, error) {
	return &statsService.QueryStatsResponse{}, nil
}

func startHotSyncFakeServer(t *testing.T, f *hotSyncFakeXray) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	handlerService.RegisterHandlerServiceServer(srv, f)
	statsService.RegisterStatsServiceServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func setupRunningFakeXrayProc(t *testing.T, initialCfg string) (*xrayproc.Proc, *atomic.Int32) {
	t.Helper()
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfgPath, []byte(initialCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	regPath := filepath.Join(dir, "fakes.pids")
	t.Setenv("CLIENT_FAKE_XRAY", "1")
	t.Setenv("CLIENT_FAKE_XRAY_PIDS", regPath)

	p := xrayproc.New(exe, cfgPath, filepath.Join(dir, "xray.log"), filepath.Join(dir, "xray.pid"))
	var starts atomic.Int32
	p.OnStarted = func(_ string) {
		starts.Add(1)
	}
	if err := p.Start(); err != nil {
		t.Fatalf("启动冒充 xray 失败: %v", err)
	}
	t.Cleanup(func() {
		_ = p.Stop()
		if data, err := os.ReadFile(regPath); err == nil {
			for _, line := range strings.Fields(string(data)) {
				if pid, err := strconv.Atoi(line); err == nil && pid > 0 {
					if proc, err := os.FindProcess(pid); err == nil {
						_ = proc.Kill()
					}
				}
			}
		}
	})
	return p, &starts
}

// TestMsgSyncUsersHotSyncWithoutRestart 验证 Xray v26.12.22+ 语义：
// 移除用户（即使该用户在线且 ConfigJSON 非空）统一走 gRPC RemoveUser 热更 + 落盘，
// 不再调用 GetUsersStats 检测在线状态，也不重启 Xray 进程。
func TestMsgSyncUsersHotSyncWithoutRestart(t *testing.T) {
	const initCfg = `{"inbounds":[{"tag":"in-a","protocol":"vless","settings":{"clients":[
		{"id":"11111111-1111-1111-1111-111111111111","email":"u1.i1@panel.local"},
		{"id":"22222222-2222-2222-2222-222222222222","email":"u2.i1@panel.local"}
	]}}]}`
	const nextCfg = `{"inbounds":[{"tag":"in-a","protocol":"vless","settings":{"clients":[
		{"id":"11111111-1111-1111-1111-111111111111","email":"u1.i1@panel.local"}
	]}}]}`

	t.Run("被移除用户在线且ConfigJSON非空时仅走gRPC热更并落盘不重启Xray", func(t *testing.T) {
		fake := &hotSyncFakeXray{
			online: []*statsService.UserStat{
				{Email: "u2.i1@panel.local", Ips: []*statsService.OnlineIPEntry{{Ip: "1.2.3.4"}}},
			},
		}
		addr := startHotSyncFakeServer(t, fake)
		p, starts := setupRunningFakeXrayProc(t, initCfg)
		st := stats.New(addr)
		t.Cleanup(st.Close)
		if err := st.SeedUsers([]byte(initCfg)); err != nil {
			t.Fatal(err)
		}
		_, pidBefore, _, _ := p.Status()
		startsBefore := starts.Load()

		c := &Client{Xray: p, Stats: st}
		res := c.dispatch(mustMsg(t, protocol.MsgSyncUsers, protocol.SyncUsersPayload{
			Users: map[string][]protocol.User{
				"in-a": {{Email: "u1.i1@panel.local", UUID: "11111111-1111-1111-1111-111111111111"}},
			},
			ConfigJSON: nextCfg,
		}))
		if res == nil || !res.OK {
			t.Fatalf("热更新应成功，实际: %+v", res)
		}
		if starts.Load() != startsBefore {
			t.Fatalf("不得重启 Xray，starts=%d, want %d", starts.Load(), startsBefore)
		}
		_, pidAfter, _, _ := p.Status()
		if pidAfter != pidBefore {
			t.Fatalf("PID 不得变化，before=%d after=%d", pidBefore, pidAfter)
		}
		fake.mu.Lock()
		ops := append([]string(nil), fake.removedOps...)
		onlineCalls := fake.getOnlineN
		fake.mu.Unlock()
		if len(ops) != 1 || ops[0] != "in-a/u2.i1@panel.local" {
			t.Fatalf("应走 gRPC RemoveUser 移除 u2，实际 %v", ops)
		}
		if onlineCalls != 0 {
			t.Fatalf("不得再额外调用 GetUsersStats，实际调用 %d 次", onlineCalls)
		}
		gotCfg, err := os.ReadFile(p.ConfigPath)
		if err != nil || string(gotCfg) != nextCfg {
			t.Fatalf("热更新后应顺带将新配置落盘，got=%s err=%v", gotCfg, err)
		}
	})

	t.Run("落盘校验失败时返回错误且不覆盖旧磁盘配置也不重启", func(t *testing.T) {
		fake := &hotSyncFakeXray{
			online: []*statsService.UserStat{
				{Email: "u2.i1@panel.local", Ips: []*statsService.OnlineIPEntry{{Ip: "1.2.3.4"}}},
			},
		}
		addr := startHotSyncFakeServer(t, fake)
		p, starts := setupRunningFakeXrayProc(t, initCfg)
		st := stats.New(addr)
		t.Cleanup(st.Close)
		if err := st.SeedUsers([]byte(initCfg)); err != nil {
			t.Fatal(err)
		}
		_, pidBefore, _, _ := p.Status()
		startsBefore := starts.Load()

		c := &Client{Xray: p, Stats: st}
		res := c.dispatch(mustMsg(t, protocol.MsgSyncUsers, protocol.SyncUsersPayload{
			Users: map[string][]protocol.User{
				"in-a": {{Email: "u1.i1@panel.local", UUID: "11111111-1111-1111-1111-111111111111"}},
			},
			ConfigJSON: `{"inbounds":[{"tag":"BADTEST"}]}`,
		}))
		if res == nil || res.OK {
			t.Fatalf("落盘校验失败必须返回 OK=false，实际: %+v", res)
		}
		if starts.Load() != startsBefore {
			t.Fatalf("校验失败时不得重启 Xray，starts=%d", starts.Load())
		}
		_, pidAfter, _, _ := p.Status()
		if pidAfter != pidBefore {
			t.Fatalf("PID 不得变化，before=%d after=%d", pidBefore, pidAfter)
		}
		gotCfg, _ := os.ReadFile(p.ConfigPath)
		if string(gotCfg) != initCfg {
			t.Fatalf("校验失败不得覆盖磁盘旧配置，got=%s", gotCfg)
		}
	})

	t.Run("ConfigJSON为空时仅热更新不重启", func(t *testing.T) {
		fake := &hotSyncFakeXray{
			online: []*statsService.UserStat{
				{Email: "u2.i1@panel.local", Ips: []*statsService.OnlineIPEntry{{Ip: "1.2.3.4"}}},
			},
		}
		addr := startHotSyncFakeServer(t, fake)
		p, starts := setupRunningFakeXrayProc(t, initCfg)
		st := stats.New(addr)
		t.Cleanup(st.Close)
		if err := st.SeedUsers([]byte(initCfg)); err != nil {
			t.Fatal(err)
		}
		_, pidBefore, _, _ := p.Status()
		startsBefore := starts.Load()

		c := &Client{Xray: p, Stats: st}
		res := c.dispatch(mustMsg(t, protocol.MsgSyncUsers, protocol.SyncUsersPayload{
			Users: map[string][]protocol.User{
				"in-a": {{Email: "u1.i1@panel.local", UUID: "11111111-1111-1111-1111-111111111111"}},
			},
			ConfigJSON: "",
		}))
		if res == nil || !res.OK {
			t.Fatalf("ConfigJSON 为空时应走热更新成功: %+v", res)
		}
		if starts.Load() != startsBefore {
			t.Fatalf("不得重启，starts=%d", starts.Load())
		}
		_, pidAfter, _, _ := p.Status()
		if pidAfter != pidBefore {
			t.Fatalf("PID 不得变化，before=%d after=%d", pidBefore, pidAfter)
		}
	})
}
