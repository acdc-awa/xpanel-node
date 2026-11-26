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

type smartRestartFakeXray struct {
	handlerService.UnimplementedHandlerServiceServer
	statsService.UnimplementedStatsServiceServer

	mu         sync.Mutex
	online     []*statsService.UserStat
	removedOps []string
	getOnlineN int
}

func (f *smartRestartFakeXray) AlterInbound(_ context.Context, req *handlerService.AlterInboundRequest) (*handlerService.AlterInboundResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if strings.HasSuffix(req.Operation.GetType(), "RemoveUserOperation") {
		op := &handlerService.RemoveUserOperation{}
		_ = proto.Unmarshal(req.Operation.GetValue(), op)
		f.removedOps = append(f.removedOps, req.Tag+"/"+op.GetEmail())
	}
	return &handlerService.AlterInboundResponse{}, nil
}

func (f *smartRestartFakeXray) GetUsersStats(_ context.Context, _ *statsService.GetUsersStatsRequest) (*statsService.GetUsersStatsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getOnlineN++
	return &statsService.GetUsersStatsResponse{Users: f.online}, nil
}

func (f *smartRestartFakeXray) QueryStats(_ context.Context, _ *statsService.QueryStatsRequest) (*statsService.QueryStatsResponse, error) {
	return &statsService.QueryStatsResponse{}, nil
}

func startSmartRestartFakeServer(t *testing.T, f *smartRestartFakeXray) string {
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

func TestMsgSyncUsersSmartRestart(t *testing.T) {
	const initCfg = `{"inbounds":[{"tag":"in-a","protocol":"vless","settings":{"clients":[
		{"id":"11111111-1111-1111-1111-111111111111","email":"u1.i1@panel.local"},
		{"id":"22222222-2222-2222-2222-222222222222","email":"u2.i1@panel.local"}
	]}}]}`
	const nextCfg = `{"inbounds":[{"tag":"in-a","protocol":"vless","settings":{"clients":[
		{"id":"11111111-1111-1111-1111-111111111111","email":"u1.i1@panel.local"}
	]}}]}`

	t.Run("被移除用户在线且ConfigJSON非空时先落盘再重启Xray", func(t *testing.T) {
		fake := &smartRestartFakeXray{
			online: []*statsService.UserStat{
				{Email: "u2.i1@panel.local", Ips: []*statsService.OnlineIPEntry{{Ip: "1.2.3.4"}}},
			},
		}
		addr := startSmartRestartFakeServer(t, fake)
		p, starts := setupRunningFakeXrayProc(t, initCfg)
		st := stats.New(addr)
		t.Cleanup(st.Close)

		// 模拟 main.go 接线：OnStarted 重建用户缓存
		prevOnStarted := p.OnStarted
		p.OnStarted = func(cfgPath string) {
			if prevOnStarted != nil {
				prevOnStarted(cfgPath)
			}
			_ = st.SeedUsersFromFile(cfgPath)
		}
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
			t.Fatalf("智能重启应成功，实际: %+v", res)
		}
		if starts.Load() != startsBefore+1 {
			t.Fatalf("应触发重启 (+1 Start)，starts=%d, want %d", starts.Load(), startsBefore+1)
		}
		_, pidAfter, _, _ := p.Status()
		if pidAfter == 0 || pidAfter == pidBefore {
			t.Fatalf("重启后应产生新 PID，before=%d after=%d", pidBefore, pidAfter)
		}
		gotCfg, err := os.ReadFile(p.ConfigPath)
		if err != nil || string(gotCfg) != nextCfg {
			t.Fatalf("重启前必须先把新配置落盘，got=%s err=%v", gotCfg, err)
		}
		fake.mu.Lock()
		removedCnt := len(fake.removedOps)
		fake.mu.Unlock()
		if removedCnt != 0 {
			t.Fatalf("走重启路径时不应再调 gRPC RemoveUser，实际调用 %v", fake.removedOps)
		}
		// OnStarted 重建缓存后，再次同名单同步时 u2 已不在缓存，不应再触发 GetUsersStats 或重启
		res2 := c.dispatch(mustMsg(t, protocol.MsgSyncUsers, protocol.SyncUsersPayload{
			Users: map[string][]protocol.User{
				"in-a": {{Email: "u1.i1@panel.local", UUID: "11111111-1111-1111-1111-111111111111"}},
			},
			ConfigJSON: nextCfg,
		}))
		if res2 == nil || !res2.OK {
			t.Fatalf("二次同步应成功: %+v", res2)
		}
		if starts.Load() != startsBefore+1 {
			t.Fatalf("缓存重建后二次同步不应再重启，starts=%d", starts.Load())
		}
	})

	t.Run("被移除用户在线但落盘校验失败时绝不拿着旧配置重启", func(t *testing.T) {
		fake := &smartRestartFakeXray{
			online: []*statsService.UserStat{
				{Email: "u2.i1@panel.local", Ips: []*statsService.OnlineIPEntry{{Ip: "1.2.3.4"}}},
			},
		}
		addr := startSmartRestartFakeServer(t, fake)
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
			t.Fatalf("校验失败时绝不能重启 Xray，starts=%d", starts.Load())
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

	t.Run("被移除用户离线时仅热更新不重启", func(t *testing.T) {
		fake := &smartRestartFakeXray{
			online: []*statsService.UserStat{
				{Email: "u1.i1@panel.local", Ips: []*statsService.OnlineIPEntry{{Ip: "1.2.3.4"}}},
			},
		}
		addr := startSmartRestartFakeServer(t, fake)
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
			t.Fatalf("离线热更新应成功: %+v", res)
		}
		if starts.Load() != startsBefore {
			t.Fatalf("离线时不得重启 Xray，starts=%d", starts.Load())
		}
		_, pidAfter, _, _ := p.Status()
		if pidAfter != pidBefore {
			t.Fatalf("离线热更新 PID 不得变化，before=%d after=%d", pidBefore, pidAfter)
		}
		fake.mu.Lock()
		ops := append([]string(nil), fake.removedOps...)
		fake.mu.Unlock()
		if len(ops) != 1 || ops[0] != "in-a/u2.i1@panel.local" {
			t.Fatalf("应走 gRPC RemoveUser 热更新，实际 %v", ops)
		}
		gotCfg, _ := os.ReadFile(p.ConfigPath)
		if string(gotCfg) != nextCfg {
			t.Fatalf("热更新后应顺带落盘新配置，got=%s", gotCfg)
		}
	})

	t.Run("ConfigJSON为空时即使被移除用户在线也不重启", func(t *testing.T) {
		fake := &smartRestartFakeXray{
			online: []*statsService.UserStat{
				{Email: "u2.i1@panel.local", Ips: []*statsService.OnlineIPEntry{{Ip: "1.2.3.4"}}},
			},
		}
		addr := startSmartRestartFakeServer(t, fake)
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
			t.Fatalf("ConfigJSON 为空时不得重启，starts=%d", starts.Load())
		}
		_, pidAfter, _, _ := p.Status()
		if pidAfter != pidBefore {
			t.Fatalf("PID 不得变化，before=%d after=%d", pidBefore, pidAfter)
		}
		fake.mu.Lock()
		n := fake.getOnlineN
		ops := append([]string(nil), fake.removedOps...)
		fake.mu.Unlock()
		if n != 0 {
			t.Fatalf("ConfigJSON 为空时不应查询 GetUsersStats，实际 %d", n)
		}
		if len(ops) != 1 || ops[0] != "in-a/u2.i1@panel.local" {
			t.Fatalf("应走 gRPC RemoveUser 热更新，实际 %v", ops)
		}
	})
}
