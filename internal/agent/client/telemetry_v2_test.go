package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/acdc-awa/xpanel-node/internal/agent/collector"
	"github.com/acdc-awa/xpanel-node/internal/agent/outbox"
	"github.com/acdc-awa/xpanel-node/internal/agent/xrayproc"
	"github.com/acdc-awa/xpanel-node/pkg/protocol"
)

// telemetryMaster 记录收到的所有协议帧，用于端到端验证 telemetry_v2 与旧模式回退行为。
type telemetryMaster struct {
	srv  *httptest.Server
	caps []string

	mu        sync.Mutex
	auth      *protocol.AuthPayload
	frames    map[string][]json.RawMessage
	rawFrames []string
}

func newTelemetryMaster(t *testing.T, caps []string) *telemetryMaster {
	t.Helper()
	m := &telemetryMaster{
		caps:   caps,
		frames: make(map[string][]json.RawMessage),
	}
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		_, data, err := ws.ReadMessage()
		if err != nil {
			return
		}
		msg, err := protocol.Decode(data)
		if err != nil || msg.Type != protocol.MsgAuth {
			return
		}
		var ap protocol.AuthPayload
		_ = msg.PayloadTo(&ap)
		m.mu.Lock()
		m.auth = &ap
		m.mu.Unlock()

		raw, err := protocol.Encode(protocol.MsgAuthOK, msg.ID, protocol.AuthOKPayload{OK: true, Caps: m.caps})
		if err != nil {
			return
		}
		if err := ws.WriteMessage(websocket.TextMessage, raw); err != nil {
			return
		}
		for {
			_, data, err := ws.ReadMessage()
			if err != nil {
				return
			}
			fm, err := protocol.Decode(data)
			if err != nil {
				continue
			}
			m.mu.Lock()
			m.frames[fm.Type] = append(m.frames[fm.Type], append(json.RawMessage(nil), fm.Payload...))
			m.rawFrames = append(m.rawFrames, string(data))
			m.mu.Unlock()
		}
	}))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *telemetryMaster) count(typ string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.frames[typ])
}

func (m *telemetryMaster) payloads(typ string) []json.RawMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]json.RawMessage, len(m.frames[typ]))
	copy(out, m.frames[typ])
	return out
}

func (m *telemetryMaster) waitCount(t *testing.T, typ string, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if m.count(typ) >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待 %d 帧 %s 超时（实际 %d 帧）", want, typ, m.count(typ))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func startTestTelemetryClient(t *testing.T, master *telemetryMaster, mutate func(*Client)) *Client {
	t.Helper()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfgPath, []byte(`{"inbounds":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	col := collector.New()
	t.Cleanup(col.Close)

	c := &Client{
		BaseURL:         "ws" + strings.TrimPrefix(master.srv.URL, "http"),
		NodeID:          "node-v2",
		Secret:          "sec-v2",
		Heartbeat:       40 * time.Millisecond,
		MetricsInterval: 40 * time.Millisecond,
		OnlineInterval:  40 * time.Millisecond,
		CollectInterval: time.Hour,
		ReportInterval:  time.Hour,
		Xray:            xrayproc.New("/nonexistent/xray", cfgPath, filepath.Join(dir, "xray.log"), filepath.Join(dir, "xray.pid")),
		Collector:       col,
		Outbox:          outbox.New(""),
	}
	c.xrayVersion.Store("26.12.22")
	c.pending = make(map[trafficKey]*pendingEntry)
	c.cycles = make(map[string]uint64)
	c.sentThisConn = make(map[string]struct{})
	c.ensureChannels()
	if mutate != nil {
		mutate(c)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		backoff := time.Second
		_ = c.connectAndServe(ctx, &backoff)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	select {
	case <-c.reportKick:
	case <-time.After(3 * time.Second):
		t.Fatal("等待认证握手超时")
	}
	return c
}

// TestTelemetryV2_SplitsChannelsAndStopsHeartbeat 验证协商 telemetry_v2 后：
// 1. auth 首帧即携带 caps/version/xray_version/xray_running/disk_hash；
// 2. 不再发送周期 heartbeat；
// 3. metrics 按周期发送且不带 user_rates/boot_id/xray_running；
// 4. online 0 在线用户时必带 "online_users":0；
// 5. node_event 稳态零发送，磁盘哈希或版本变化后立即发送且只发一帧。
func TestTelemetryV2_SplitsChannelsAndStopsHeartbeat(t *testing.T) {
	oldCheck := nodeEventCheckInterval
	nodeEventCheckInterval = 60 * time.Millisecond
	t.Cleanup(func() { nodeEventCheckInterval = oldCheck })

	master := newTelemetryMaster(t, []string{protocol.CapTrafficAck, protocol.CapMetricsSplit, protocol.CapTelemetryV2})
	c := startTestTelemetryClient(t, master, nil)

	// 1. 校验 auth 首帧已交接初始状态与元数据
	master.mu.Lock()
	ap := master.auth
	master.mu.Unlock()
	if ap == nil {
		t.Fatal("未收到 auth 首帧")
	}
	if ap.XrayRunning == nil || *ap.XrayRunning != false {
		t.Fatalf("auth.xray_running 应显式为 false，实际 %v", ap.XrayRunning)
	}
	if ap.XrayVersion != "26.12.22" || ap.DiskHash == "" || len(ap.Caps) == 0 {
		t.Fatalf("auth 首帧缺少元数据: %+v", ap)
	}

	// 2. 等待 metrics 和 online 各至少收到 2 帧
	master.waitCount(t, protocol.MsgMetrics, 2)
	master.waitCount(t, protocol.MsgOnline, 2)

	// 反向断言：telemetry_v2 下不得发送 heartbeat，稳态下也不得发送 node_event
	time.Sleep(120 * time.Millisecond)
	if hb := master.count(protocol.MsgHeartbeat); hb != 0 {
		t.Fatalf("telemetry_v2 下不应发送 heartbeat，实际收到 %d 帧", hb)
	}
	if ev := master.count(protocol.MsgNodeEvent); ev != 0 {
		t.Fatalf("稳态下不应发送 node_event，实际收到 %d 帧", ev)
	}

	// 3. 检查 online 首帧必须显式包含 "online_users":0
	onlines := master.payloads(protocol.MsgOnline)
	if !strings.Contains(string(onlines[0]), `"online_users":0`) {
		t.Fatalf("0 用户 online 帧必须显式带 online_users:0，实际: %s", string(onlines[0]))
	}

	// 4. 检查 metrics 帧不含 user_rates / boot_id / xray_running
	ms := string(master.payloads(protocol.MsgMetrics)[0])
	for _, forbid := range []string{`"user_rates"`, `"boot_id"`, `"xray_running"`} {
		if strings.Contains(ms, forbid) {
			t.Fatalf("telemetry_v2 metrics 帧不应携带 %s: %s", forbid, ms)
		}
	}

	// 5. 外部改盘导致 disk_hash 变化：本地巡检 / TriggerNodeEvent 应立即推送 1 帧 node_event
	if err := os.WriteFile(c.Xray.ConfigPath, []byte(`{"inbounds":[{"tag":"changed"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	c.TriggerNodeEvent()
	master.waitCount(t, protocol.MsgNodeEvent, 1)

	var ev protocol.NodeEventPayload
	if err := json.Unmarshal(master.payloads(protocol.MsgNodeEvent)[0], &ev); err != nil {
		t.Fatal(err)
	}
	if ev.DiskHash == "" || ev.DiskHash == ap.DiskHash {
		t.Fatalf("node_event 应上报变更后的 disk_hash: old=%s new=%s", ap.DiskHash, ev.DiskHash)
	}

	// 再次触发无变化 → 不得重复发送
	c.TriggerNodeEvent()
	c.TriggerHeartbeat() // telemetry_v2 下路由到 TriggerNodeEvent
	time.Sleep(150 * time.Millisecond)
	if got := master.count(protocol.MsgNodeEvent); got != 1 {
		t.Fatalf("状态未再变化时 node_event 应停留在 1 帧，实际 %d 帧", got)
	}
}

// TestTelemetryV2_LegacyMasterFallback 验证旧主控（无 telemetry_v2 能力）自动回退旧 heartbeat。
func TestTelemetryV2_LegacyMasterFallback(t *testing.T) {
	master := newTelemetryMaster(t, []string{protocol.CapTrafficAck, protocol.CapMetricsSplit})
	_ = startTestTelemetryClient(t, master, nil)

	master.waitCount(t, protocol.MsgHeartbeat, 2)
	master.waitCount(t, protocol.MsgMetrics, 2)

	if got := master.count(protocol.MsgOnline); got != 0 {
		t.Fatalf("旧主控下不应发送 online，实际 %d 帧", got)
	}
	if got := master.count(protocol.MsgNodeEvent); got != 0 {
		t.Fatalf("旧主控下不应发送 node_event，实际 %d 帧", got)
	}
}

// TestDispatchGetStatusIncludesOnDemandFields 验证 get_status 返回 caps / boot_id / disk_hash 等按需详情。
func TestDispatchGetStatusIncludesOnDemandFields(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfgPath, []byte(`{"inbounds":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	col := collector.New()
	t.Cleanup(col.Close)

	c := setupClient(t)
	c.Collector = col
	c.Xray = xrayproc.New("/nonexistent/xray", cfgPath, filepath.Join(dir, "xray.log"), filepath.Join(dir, "xray.pid"))
	c.xrayVersion.Store("26.12.22")

	res := c.dispatch(mustMsg(t, protocol.MsgGetStatus, nil))
	if res == nil || !res.OK {
		t.Fatalf("get_status 应成功: %+v", res)
	}
	sd, ok := res.Data.(protocol.StatusData)
	if !ok {
		t.Fatalf("StatusData 类型不符: %T", res.Data)
	}
	if len(sd.Caps) != len(agentCaps) || sd.DiskHash == "" || sd.XrayVersion != "26.12.22" {
		t.Fatalf("get_status 按需字段缺失: %+v", sd)
	}
}

// TestApplyAgentSettingsOnlineInterval 验证 online_interval_sec 的默认值、正常设置与 clamp（2s–30m）。
func TestApplyAgentSettingsOnlineInterval(t *testing.T) {
	c := setupClient(t)
	c.ensureChannels()
	if got := c.effectiveOnline(); got != 5*time.Second {
		t.Fatalf("默认 effectiveOnline 应为 5s，实际 %s", got)
	}

	res := c.dispatch(mustMsg(t, protocol.MsgAgentSettings, protocol.AgentSettingsPayload{OnlineIntervalSec: 10}))
	if res == nil || !res.OK || c.effectiveOnline() != 10*time.Second {
		t.Fatalf("设置 online=10s 失败: res=%+v, got=%s", res, c.effectiveOnline())
	}
	c.dispatch(mustMsg(t, protocol.MsgAgentSettings, protocol.AgentSettingsPayload{OnlineIntervalSec: 1}))
	if got := c.effectiveOnline(); got != minOnlineInterval {
		t.Fatalf("online=1s 应 clamp 到 2s，实际 %s", got)
	}
	c.dispatch(mustMsg(t, protocol.MsgAgentSettings, protocol.AgentSettingsPayload{OnlineIntervalSec: 99999}))
	if got := c.effectiveOnline(); got != maxSettingsInterval {
		t.Fatalf("online 过大应 clamp 到 30m，实际 %s", got)
	}
}
