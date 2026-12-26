// Package client 实现 Agent 到主控的 WebSocket 客户端：
// 认证、心跳、断线指数退避重连、指令处理与回执、流量采集上报。
package client

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/acdc-awa/xpanel-node/internal/agent/certs"
	"github.com/acdc-awa/xpanel-node/internal/agent/collector"
	"github.com/acdc-awa/xpanel-node/internal/agent/outbox"
	"github.com/acdc-awa/xpanel-node/internal/agent/stats"
	"github.com/acdc-awa/xpanel-node/internal/agent/upgrade"
	"github.com/acdc-awa/xpanel-node/internal/agent/xrayproc"
	"github.com/acdc-awa/xpanel-node/pkg/protocol"
)

// pendingEntry 待上报的累积流量。
type pendingEntry struct {
	Up   int64
	Down int64
}

// trafficKey pending 聚合键：用户维度 (email, "")，入站维度 ("", tag)——两个维度
// 来自 xray 不同的计数器族，互不合并。
//
// cycleID 是**采集时刻**该用户的账期 ID（审计 F3）：账期切换后旧键与新键并存，切换前
// 采集到的增量留在旧键上，上报时仍带旧账期，不会被算进新套餐。
type trafficKey struct {
	email   string
	inbound string
	cycleID uint64
}

// Client 节点端客户端。
type Client struct {
	BaseURL   string // ws://<主控地址>/node/ws（连接时追加 ?node_id=）
	NodeID    string
	Secret    string
	Heartbeat time.Duration
	// MetricsInterval 快车道实时指标周期（agent.yaml 的 metrics_interval，默认 3s）。
	MetricsInterval time.Duration
	// OnlineInterval 在线用户与每用户速率上报周期（telemetry_v2，默认 5s）。
	OnlineInterval time.Duration
	ReconnectMax   time.Duration
	Xray            *xrayproc.Proc
	Collector       *collector.Collector
	Stats           *stats.Collector
	CollectInterval time.Duration
	ReportInterval  time.Duration
	// 证书落盘目录（push_cert / push_ca / sync_certs）
	CertsDir string
	// Upgrade 升级源（repo/mirror 来自节点配置 update 段）；nil = 面板触发升级不可用。
	// SelfRestart 升级完成后的重启回调（systemd 服务内由 main 注入 systemctl restart）；
	// nil = 手动运行模式，替换后仅提示手动重启。
	Upgrade     *upgrade.Fetcher
	SelfRestart func() error
	// XrayUpgrade xray 内核升级源（repo 恒为 XTLS/Xray-core，镜像沿用 update 段）；nil = 不支持内核替换。
	XrayUpgrade *upgrade.XrayFetcher
	// GeoDir 规则库目录（内核升级时从同一发布包同步 geoip.dat/geosite.dat）；空 = 默认值。
	GeoDir string
	// xrayVersion 当前内核版本缓存（启动时与内核替换后探测；心跳只读，不额外起进程）。
	xrayVersion atomic.Value // string
	// Outbox 持久化发件箱（审计 F1）：采集到的增量先落盘成不可变批次，收到主控
	// traffic_ack(ok) 才删批。nil 时 Run 内建纯内存发件箱（等价旧行为，仅供测试）。
	Outbox *outbox.Outbox

	ws        *websocket.Conn
	writeMu   sync.Mutex // 保护 ws 写（心跳/上报/回执并发）
	pendingMu sync.Mutex
	pending   map[trafficKey]*pendingEntry // by (email, inboundTag, cycleID) 维度键
	upgrading atomic.Bool                  // 面板触发升级进行中（防并发重复触发）
	// upgradingXray xray 内核替换进行中（与 agent 自升级互斥：两者都会动 /usr/local/bin 下的可执行文件）。
	upgradingXray atomic.Bool

	// ackMode 主控是否支持流量批次落库回执（auth_ok 的 caps 声明，每次建连刷新）。
	// false = 旧主控：无回执可等，发完即删（等价旧 agent 行为）。
	// true  = 新主控：批次落库后才回执，收到 ok=true 才删批（至少一次投递）。
	ackMode atomic.Bool

	// metricsMode 主控是否声明支持 metrics 快车道（auth_ok 的 caps，每次建连刷新）。
	// false = 旧主控：实时字段全部留在心跳里，字节级行为不变。
	// true  = 快车道单独发实时资源指标（telemetry_v2 下同时包含 mem/disk）。
	metricsMode atomic.Bool

	// telemetryV2 主控是否声明支持遥测协议 v2（auth_ok 的 caps 含 CapTelemetryV2）。
	// true = 停发周期 heartbeat，按 metrics / online / node_event 三条独立信道运行。
	telemetryV2 atomic.Bool

	// sentThisConn 本连接上已发出、等待主控回执的批次 ID。
	// 同一条连接上每批只发一次：主控未回执时若每轮无脑重发，一旦对端是「不回执的主控」
	// （旧版本，或写库持续失败），同一批流量会被反复累加（旧主控小时桶 upsert 是加法
	// 且无批次去重），重复计量会直接算到用户账上。收到 ok=false 立即解锁重试，
	// 连接重建后整体清空（回执可能随旧连接一起丢失）。
	sentMu       sync.Mutex
	sentThisConn map[string]struct{}

	// cycles 每用户当前账期 ID（统计键 email → cycle_id），由主控 sync_users 下发（审计 F3）。
	// 主控切换周期（购买/续费/重置）后递增并立即推送；本端发现值变化即视为发生切换，
	// 立刻采集一次把切换前的增量按旧账期封账（见 syncUserCycles）。
	// collectMu 串行化 Stats.Collect + accumulate 与 syncUserCycles（cycleChanges/sealCycle/applyCycles），
	// 避免 collectLoop 采集完增量后、accumulate 读 cycleID 前被 SyncUsers 插入 applyCycles 导致旧流量误归新账期。
	collectMu sync.Mutex
	cycleMu   sync.RWMutex
	cycles    map[string]uint64

	// 运行时设置：主控 agent_settings 下发（仅当前会话生效，agent.yaml 为兜底）。
	// 各循环各自持有 ticker，经 reset channel 动态重建。
	settingsMu      sync.Mutex
	rtReport        time.Duration
	rtHeartbeat     time.Duration
	rtMetrics       time.Duration
	rtOnline        time.Duration
	chanOnce        sync.Once
	reportReset     chan time.Duration
	heartbeatReset  chan time.Duration
	metricsReset    chan time.Duration
	collectReset    chan time.Duration
	onlineReset     chan time.Duration
	onlineLoopReset chan time.Duration
	// reportKick 立即触发一次上报（建连成功后补发积压、账期切换后尽快送达封账批次）
	reportKick chan struct{}
	// heartbeatKick 立即触发一次心跳（旧模式告警用：xray 放弃自动拉起等场景）
	heartbeatKick chan struct{}
	// nodeEventKick 立即触发一次节点状态对比，若发生变化则推送 node_event（telemetry_v2）
	nodeEventKick chan struct{}
}

// agentCaps 本 Agent 声明的能力集合（auth / heartbeat / get_status 共用单源）。
var agentCaps = []string{protocol.CapPushCA, protocol.CapSyncCerts, protocol.CapTelemetryV2}

// nodeEventCheckInterval 本地轻量哈希与状态巡检周期（兜底外部直接修改磁盘配置，无变化不发帧）。
// 包级变量供测试缩小间隔。
var nodeEventCheckInterval = 60 * time.Second

// nodeState 节点 Xray 健康状态与配置哈希快照（值可比，用于 node_event 差异判定）。
type nodeState struct {
	xrayRunning   bool
	xrayState     string
	xrayLastError string
	xrayErrorAt   int64
	xrayFailures  int
	diskHash      string
	runningHash   string
	xrayVersion   string
}

func (c *Client) ensureChannels() {
	c.chanOnce.Do(func() {
		if c.reportReset == nil {
			c.reportReset = make(chan time.Duration, 1)
		}
		if c.heartbeatReset == nil {
			c.heartbeatReset = make(chan time.Duration, 1)
		}
		if c.metricsReset == nil {
			c.metricsReset = make(chan time.Duration, 1)
		}
		if c.collectReset == nil {
			c.collectReset = make(chan time.Duration, 1)
		}
		if c.onlineReset == nil {
			c.onlineReset = make(chan time.Duration, 1)
		}
		if c.onlineLoopReset == nil {
			c.onlineLoopReset = make(chan time.Duration, 1)
		}
		if c.reportKick == nil {
			c.reportKick = make(chan struct{}, 1)
		}
		if c.heartbeatKick == nil {
			c.heartbeatKick = make(chan struct{}, 1)
		}
		if c.nodeEventKick == nil {
			c.nodeEventKick = make(chan struct{}, 1)
		}
	})
}

// Run 常驻运行：流量采集上报 + 连接/服务/重连。
func (c *Client) Run(ctx context.Context) {
	c.initXrayVersion()
	c.pending = make(map[trafficKey]*pendingEntry)
	c.cycles = make(map[string]uint64)
	c.sentThisConn = make(map[string]struct{})
	if c.Outbox == nil {
		// 未注入发件箱（测试/未配置路径）：退化为纯内存，行为与旧版一致（不落盘、不跨重启）
		c.Outbox = outbox.New("")
	}
	if err := c.Outbox.Load(); err != nil {
		// 损坏文件已在 Load 内隔离；此处仅告警，不阻断启动（拒绝启动会让节点彻底停报）
		log.Printf("agent: 流量发件箱加载告警: %v", err)
	}
	if b, e := c.Outbox.Pending(); b > 0 {
		log.Printf("agent: 从本地发件箱恢复 %d 个未确认流量批次（%d 条），待主控确认", b, e)
	}
	if !c.Outbox.Persistent() {
		log.Printf("agent: 警告——未配置发件箱路径，待上报流量不会落盘（重启即丢）")
	}
	c.ensureChannels()
	go c.collectLoop(ctx)
	go c.reportLoop(ctx)

	backoff := time.Second
	for {
		err := c.connectAndServe(ctx, &backoff)
		if err != nil {
			log.Printf("agent: 连接断开: %v（%s 后重连）", err, backoff)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		// 指数退避 (带抖动)
		backoff = time.Duration(float64(backoff) * 1.5)
		jitter := time.Duration((float64(backoff) * 0.2) * (float64(time.Now().UnixNano()%100) / 100.0))
		backoff += jitter
		if backoff > c.ReconnectMax {
			backoff = c.ReconnectMax
		}
	}
}

// collectLoop 周期性采集 xray stats 并累积到 pending。
func (c *Client) collectLoop(ctx context.Context) {
	ticker := time.NewTicker(c.effectiveCollect())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-c.collectReset:
			ticker.Reset(d)
			continue
		case <-ticker.C:
			c.collectOnce(ctx)
		}
	}
}

// collectOnce 在统一互斥锁 collectMu 下执行一次采集与账期归属累积，
// 与 syncUserCycles 严格串行，防止采集完增量后、入桶前发生账期切换。
func (c *Client) collectOnce(ctx context.Context) {
	c.collectMu.Lock()
	defer c.collectMu.Unlock()
	if c.Stats == nil {
		return
	}
	entries, err := c.Stats.Collect(ctx)
	if err != nil {
		log.Printf("agent: stats 采集失败: %v", err)
		c.Stats.Close()
		return
	}
	c.accumulate(entries)
}

// accumulate 把采集到的增量按 (email, inbound, 采集时刻账期) 累积到 pending。
// 账期 ID 在此刻取值（审计 F3）：这是「这笔字节属于哪个账期」的唯一判定点——切换周期后
// 主控推来的新 ID 只影响此后采集的增量，已经在 pending 里的旧账期增量不受影响。
func (c *Client) accumulate(entries []stats.Entry) {
	if len(entries) == 0 {
		return
	}
	total := int64(0)
	for _, e := range entries {
		total += e.Up + e.Down
	}
	if total > 0 {
		log.Printf("agent: 采集到流量 delta=%d 字节（%d 条）", total, len(entries))
	}
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	for _, e := range entries {
		k := trafficKey{email: e.Email, inbound: e.Inbound, cycleID: c.cycleFor(e.Email)}
		p, ok := c.pending[k]
		if !ok {
			p = &pendingEntry{}
			c.pending[k] = p
		}
		p.Up += e.Up
		p.Down += e.Down
	}
}

// cycleFor 取某统计键（email）当前账期 ID（未下发/入站维度条目返回 0）。
func (c *Client) cycleFor(email string) uint64 {
	if email == "" {
		return 0 // 入站维度条目无用户账期
	}
	c.cycleMu.RLock()
	defer c.cycleMu.RUnlock()
	return c.cycles[email]
}

// cycleChanges 只读比对：返回主控名单里「账期与本地记录不同」的用户统计键。
// 新出现的用户（本地无记录）不算变化——它没有需要封账的旧增量。
func (c *Client) cycleChanges(users map[string][]protocol.User) []string {
	c.cycleMu.RLock()
	defer c.cycleMu.RUnlock()
	var changed []string
	for _, list := range users {
		for _, u := range list {
			if u.Email == "" || u.CycleID == 0 {
				continue // 旧主控不下发账期（0），不做切换处理
			}
			if old, ok := c.cycles[u.Email]; ok && old != u.CycleID {
				changed = append(changed, u.Email)
			}
		}
	}
	return changed
}

// applyCycles 用主控名单刷新账期映射（必须在封账采集**之后**调用，否则封账增量会被打上新账期）。
func (c *Client) applyCycles(users map[string][]protocol.User) {
	c.applyCyclesExcept(users, nil)
}

// applyCyclesExcept 刷新除 except 集合外用户的账期映射；sealCycle 采集失败时用它保留受影响用户的旧账期。
func (c *Client) applyCyclesExcept(users map[string][]protocol.User, except []string) {
	var skip map[string]struct{}
	if len(except) > 0 {
		skip = make(map[string]struct{}, len(except))
		for _, email := range except {
			skip[email] = struct{}{}
		}
	}
	c.cycleMu.Lock()
	defer c.cycleMu.Unlock()
	for _, list := range users {
		for _, u := range list {
			if u.Email == "" || u.CycleID == 0 {
				continue
			}
			if _, ok := skip[u.Email]; ok {
				continue
			}
			c.cycles[u.Email] = u.CycleID
		}
	}
}

// syncUserCycles 在统一互斥锁 collectMu 下完成「检测账期变更 → 封账采集 → 更新账期映射」，
// 防止 collectLoop 在 Collect 与 accumulate 之间被 SyncUsers 插入 applyCycles 导致旧流量误归新账期。
// 若 sealCycle 内部采集失败，受影响用户的旧 CycleID 保持不变。返回是否触发了有效封账采集。
func (c *Client) syncUserCycles(users map[string][]protocol.User) bool {
	c.collectMu.Lock()
	defer c.collectMu.Unlock()

	changed := c.cycleChanges(users)
	if len(changed) == 0 {
		c.applyCycles(users)
		return false
	}
	if !c.sealCycle(changed) {
		c.applyCyclesExcept(users, changed)
		return false
	}
	c.applyCycles(users)
	return true
}

// sealCycle 账期切换封账（审计 F3）：立即采集一次并累积到 pending。
//
// 调用时机在 applyCycles **之前**，因此这次采集出来的增量带的是**旧账期** ID——正是我们要
// 的语义：切换前已经产生、但还没被上报的流量归旧账期，此后采集的才归新账期。分割点在
// 收到新名单的瞬间（≈主控提交切换的时刻 + 推送延迟），比只按上报周期切分精确得多。
//
// 采集失败时返回 false 并重置连接，调用方据此保留受影响用户的旧 CycleID，防止未采净的旧账期
// 流量在后续采集中扣减新套餐额度。
func (c *Client) sealCycle(changed []string) bool {
	if c.Stats == nil {
		return false
	}
	entries, err := c.Stats.Collect(context.Background())
	if err != nil {
		log.Printf("agent: 账期切换封账采集失败（%d 个用户），保持原账期待下次重试: %v", len(changed), err)
		c.Stats.Close()
		return false
	}
	c.accumulate(entries)
	if len(entries) > 0 {
		log.Printf("agent: 账期切换封账：%d 个用户账期变更，已按旧账期采集 %d 条增量", len(changed), len(entries))
	}
	return true
}

// reportLoop 周期上报：把 pending 封成持久化批次并发送未确认批次；失败保留（重连后补报）。
func (c *Client) reportLoop(ctx context.Context) {
	ticker := time.NewTicker(c.effectiveReport())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-c.reportReset:
			ticker.Reset(d)
			continue
		case <-c.reportKick:
			// 建连成功/账期切换后的即时补发：不重置 ticker，只多做一轮
			c.reportPending()
		case <-ticker.C:
			c.reportPending()
		}
	}
}

// kickReport 非阻塞触发一次立即上报。
func (c *Client) kickReport() {
	select {
	case c.reportKick <- struct{}{}:
	default: // 已有待处理的 kick，无需重复
	}
}

// maxBatchesPerTick 单轮最多发送的批次数：长时间离线后积压可能有上千批，一次性全推会在
// 单个连接上形成突发；每轮（默认 60s）推 20 批，积压 1 天约 24 分钟排空，且下一轮 tick
// 会继续推进。不设上限的话，突发反而更容易触发主控侧写库竞争。
const maxBatchesPerTick = 20

// reportPending 把内存 pending 封成持久化批次，然后按 FIFO 发送未确认批次。
//
// 关键不变量：**批次的 Entries 一旦创建不可再变**——主控按 BatchID 去重，若同一 ID 两次
// 投递内容不同，后加的部分会被去重丢掉。因此新采集的数据一律进新批次，绝不并入已建批次。
// 这也是「删批只认主控 ACK」的前提：没收到 ACK 就重发，重复由主控去重吸收。
func (c *Client) reportPending() {
	c.flushPendingToOutbox()
	c.drainOutbox()
}

// flushPendingToOutbox 把内存 pending 落盘为一批（落盘失败则原样放回，下轮重试）。
func (c *Client) flushPendingToOutbox() {
	c.pendingMu.Lock()
	if len(c.pending) == 0 {
		c.pendingMu.Unlock()
		return
	}
	entries := make([]outbox.Entry, 0, len(c.pending))
	for k, p := range c.pending {
		entries = append(entries, outbox.Entry{
			Email:   k.email,
			Inbound: k.inbound,
			Up:      p.Up,
			Down:    p.Down,
			CycleID: k.cycleID,
		})
	}
	// 先清空再落盘：落盘失败要把这批放回（与旧 restorePending 语义一致）
	c.pending = make(map[trafficKey]*pendingEntry)
	c.pendingMu.Unlock()

	if _, ok, err := c.Outbox.Append(entries); err != nil {
		log.Printf("agent: 流量批次落盘失败，保留待下轮重试: %v", err)
		c.restorePending(entries)
	} else if !ok {
		c.restorePending(entries) // 空批次（理论不可达）：放回避免丢数据
	}
}

// drainOutbox 发送未确认批次（FIFO，每轮上限 maxBatchesPerTick）。
// 发送失败不删批、不重排：留在队首下轮重发。连接已坏时主动断开触发重连。
func (c *Client) drainOutbox() {
	if dropped := c.Outbox.DropExpired(time.Now()); dropped > 0 {
		log.Printf("agent: 警告——发件箱丢弃 %d 个超龄/超量批次（超出保留期，主控不会收到这批流量）", dropped)
	}
	if !c.connected() {
		// 未连接：批次留在发件箱即可（这是它存在的意义），不必每轮刷失败日志；
		// 重连后 connectAndServe 会 kickReport 立即补发。
		return
	}
	ackMode := c.ackMode.Load()
	sent := 0
	for i := 0; i < maxBatchesPerTick; i++ {
		// 等回执模式跳过本连接已发出的批次（拿下一个未发的），避免无谓重发；
		// 降级模式批次发完即删，队列里不会留下已发未删的项，跳过集合恒为空。
		b, ok := c.Outbox.OldestExcept(c.awaitingAck)
		if !ok {
			break
		}
		if err := c.sendBatch(b); err != nil {
			log.Printf("agent: traffic_report 发送失败，批次保留待补报 (batch=%s seq=%d): %v", b.ID, b.Seq, err)
			c.TriggerReconnect() // 写失败说明连接已坏：关闭唤醒读循环，避免僵尸连接
			return
		}
		sent++
		if !ackMode {
			// 旧主控没有落库回执：发完即删，与旧 agent 行为一致。绝不能留着重发——
			// 旧主控小时桶 upsert 是加法且无批次去重，重发会把同一批流量重复计到用户账上。
			if _, err := c.Outbox.Ack(b.ID); err != nil {
				log.Printf("agent: 删除已发送批次失败 (batch=%s): %v（下轮会重发，旧主控无去重）", b.ID, err)
			}
			continue
		}
		c.markSent(b.ID)
		log.Printf("agent: 已上报流量批次 %s（seq=%d, %d 条, %d 字节），等待主控回执",
			b.ID, b.Seq, len(b.Entries), b.Up()+b.Down())
	}
	if batches, _ := c.Outbox.Pending(); batches > 0 {
		if ackMode {
			log.Printf("agent: 发件箱仍有 %d 个批次未确认（本轮发出 %d 个，其余已发出待回执）", batches, sent)
		} else {
			log.Printf("agent: 发件箱仍有 %d 个批次待发送，下轮继续", batches)
		}
	}
}

// markSent 记录本连接已发出某批次（同连接内不再重发，等主控回执）。
func (c *Client) markSent(batchID string) {
	c.sentMu.Lock()
	c.sentThisConn[batchID] = struct{}{}
	c.sentMu.Unlock()
}

// clearSent 解除「已发出待回执」标记，允许下轮重发：主控明确回绝（ok=false）或已确认删除时调用。
func (c *Client) clearSent(batchID string) {
	c.sentMu.Lock()
	delete(c.sentThisConn, batchID)
	c.sentMu.Unlock()
}

// resetSent 清空标记（每次建连后调用）：旧连接上未收到回执的批次需要在新连接上重发，
// 重复由主控去重吸收。
func (c *Client) resetSent() {
	c.sentMu.Lock()
	c.sentThisConn = make(map[string]struct{})
	c.sentMu.Unlock()
}

// awaitingAck 该批次是否已在本连接发出、正在等主控回执。
func (c *Client) awaitingAck(batchID string) bool {
	c.sentMu.Lock()
	defer c.sentMu.Unlock()
	_, ok := c.sentThisConn[batchID]
	return ok
}

// connected 当前是否持有可用连接。
func (c *Client) connected() bool {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.ws != nil
}

// sendBatch 发送单个批次（不等待回执；回执由读循环的 traffic_ack 处理）。
func (c *Client) sendBatch(b outbox.Batch) error {
	entries := make([]protocol.TrafficEntry, 0, len(b.Entries))
	for _, e := range b.Entries {
		entries = append(entries, protocol.TrafficEntry{
			UserID:    0, // 用户维度主控按 email 匹配；入站维度（Inbound 非空）主控只累计入站计数
			Email:     e.Email,
			Inbound:   e.Inbound,
			UpBytes:   e.Up,
			DownBytes: e.Down,
			CycleID:   e.CycleID,
		})
	}
	return c.send(protocol.MsgTrafficReport, "", protocol.TrafficReportPayload{
		Entries: entries,
		Period:  time.Now().UTC().Format(time.RFC3339),
		BatchID: b.ID,
		Seq:     b.Seq,
		BootID:  b.BootID,
	})
}

// restorePending 落盘失败后把数据放回 pending（键含账期，放回不改变归属）。
func (c *Client) restorePending(entries []outbox.Entry) {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	for _, e := range entries {
		k := trafficKey{email: e.Email, inbound: e.Inbound, cycleID: e.CycleID}
		p, ok := c.pending[k]
		if !ok {
			p = &pendingEntry{}
			c.pending[k] = p
		}
		p.Up += e.Up
		p.Down += e.Down
	}
}

func (c *Client) wsURL() string {
	u, _ := url.Parse(c.BaseURL)
	q := u.Query()
	q.Set("node_id", c.NodeID)
	u.RawQuery = q.Encode()
	return u.String()
}

// snapshotNodeState 采集当前节点 Xray 健康状态与配置哈希。
func (c *Client) snapshotNodeState() nodeState {
	var st nodeState
	if c.Xray != nil {
		st.xrayRunning = c.Xray.IsRunning()
		h := c.Xray.Health()
		st.xrayState = h.State
		st.xrayLastError = h.LastError
		st.xrayFailures = h.Failures
		if !h.ErrorAt.IsZero() {
			st.xrayErrorAt = h.ErrorAt.Unix()
		}
		st.diskHash, st.runningHash = c.Xray.Hashes()
	}
	if v, ok := c.xrayVersion.Load().(string); ok {
		st.xrayVersion = v
	}
	return st
}

// buildAuthPayload 构造建连首帧 auth 载荷（含静态元数据与初始状态）并返回对应的 nodeState 基准。
func (c *Client) buildAuthPayload() (protocol.AuthPayload, nodeState) {
	st := c.snapshotNodeState()
	p := protocol.AuthPayload{
		NodeID:      c.NodeID,
		Secret:      c.Secret,
		Version:     upgrade.Version,
		XrayVersion: st.xrayVersion,
		Caps:        append([]string(nil), agentCaps...),
	}
	if c.Collector != nil {
		p.BootID = c.Collector.BootID()
		p.NICs = toProtocolNICInfos(c.Collector.NICList())
	}
	if c.Xray != nil {
		running := st.xrayRunning
		p.XrayRunning = &running
		p.XrayState = st.xrayState
		p.XrayLastError = st.xrayLastError
		p.XrayErrorAt = st.xrayErrorAt
		p.XrayFailures = st.xrayFailures
		p.DiskHash = st.diskHash
		p.RunningHash = st.runningHash
	}
	return p, st
}

// connectAndServe 建立连接并进入消息循环（返回时连接已关闭）。
func (c *Client) connectAndServe(ctx context.Context, backoff *time.Duration) error {
	c.ensureChannels()
	ws, _, err := websocket.DefaultDialer.Dial(c.wsURL(), nil)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	c.ws = ws
	c.writeMu.Unlock()
	defer func() {
		c.writeMu.Lock()
		c.ws = nil
		c.writeMu.Unlock()
		_ = ws.Close()
	}()
	ws.SetReadLimit(1024 * 1024)

	// 认证（首帧顺带交接静态元数据与初始状态，旧主控忽略多余字段）
	authPayload, initState := c.buildAuthPayload()
	if err := c.send(protocol.MsgAuth, "", authPayload); err != nil {
		return err
	}
	_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, data, err := ws.ReadMessage()
	if err != nil {
		return err
	}
	msg, err := protocol.Decode(data)
	if err != nil || msg.Type != protocol.MsgAuthOK {
		return errAuthRejected
	}
	// 能力协商：主控声明 CapTrafficAck 才等回执，否则降级发完即删（旧主控没有回执，
	// 等下去只会让批次永远留在发件箱里反复重发，反而被旧主控重复计量）。
	var authOK protocol.AuthOKPayload
	if err := msg.PayloadTo(&authOK); err != nil {
		log.Printf("agent: 认证回执载荷解析失败（按旧主控处理，流量发完即删）: %v", err)
	}
	c.ackMode.Store(authOK.HasCap(protocol.CapTrafficAck))
	// 遥测协议协商：telemetry_v2 优先；未声明时回退 metrics_split / heartbeat 旧行为。
	v2 := authOK.HasCap(protocol.CapTelemetryV2)
	c.telemetryV2.Store(v2)
	c.metricsMode.Store(v2 || authOK.HasCap(protocol.CapMetricsSplit))
	c.resetSent()
	const (
		// 主控 ping 间隔 54s（PongWait*9/10），90s 只靠 ping 续命、留足网络抖动余量
		pongWait = 90 * time.Second
	)
	_ = ws.SetReadDeadline(time.Now().Add(pongWait))
	ws.SetPingHandler(func(appData string) error {
		_ = ws.SetReadDeadline(time.Now().Add(pongWait))
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		if c.ws != nil {
			_ = c.ws.SetWriteDeadline(time.Now().Add(writeTimeout))
			return c.ws.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(writeTimeout))
		}
		return nil
	})
	ws.SetPongHandler(func(string) error {
		_ = ws.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})
	log.Printf("agent: 已连上主控（node=%s, telemetry_v2=%v）", c.NodeID, v2)

	// 连接成功，重置退避时间
	*backoff = time.Second

	// ctx 取消时关闭连接，中断阻塞中的 ReadMessage（否则 SIGTERM 无法退出）
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = ws.Close()
		case <-done:
		}
	}()

	// 按协商结果启动连接级遥测循环；返回前等待所有循环退出，确保重连时无专用 gRPC 连接并发竞争。
	hbCtx, hbCancel := context.WithCancel(ctx)
	var loopWG sync.WaitGroup
	defer func() {
		hbCancel()
		loopWG.Wait()
	}()
	startLoop := func(fn func()) {
		loopWG.Add(1)
		go func() {
			defer loopWG.Done()
			fn()
		}()
	}
	if v2 {
		startLoop(func() { c.metricsLoop(hbCtx, ws) })
		startLoop(func() { c.onlineLoop(hbCtx, ws) })
		startLoop(func() { c.nodeEventLoop(hbCtx, ws, initState) })
	} else {
		startLoop(func() { c.onlinePullLoop(hbCtx) })
		startLoop(func() { c.heartbeatLoop(hbCtx, ws) })
		if c.metricsMode.Load() {
			startLoop(func() { c.metricsLoop(hbCtx, ws) })
		}
	}

	// 建连即补发积压（离线期间落盘的批次 + 上次未确认的批次），不必等下一个上报周期
	c.kickReport()

	// 消息循环
	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			return err
		}
		m, err := protocol.Decode(data)
		if err != nil {
			continue
		}
		c.handle(m)
	}
}

var errAuthRejected = &wsError{msg: "认证被拒绝"}

// writeTimeout 单次 WebSocket 写超时（心跳/上报/回执/pong 统一使用）。
const writeTimeout = 10 * time.Second

type wsError struct{ msg string }

func (e *wsError) Error() string { return e.msg }

// send 写消息（并发安全）。
func (c *Client) send(typ, id string, payload any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.ws == nil {
		return errNoConn
	}
	return c.sendLocked(typ, id, payload)
}

var errNoConn = &wsError{msg: "未连接"}

// sendLocked 写消息（调用方需持有 writeMu）。
// gorilla 的写 deadline 是连接级持久状态（pong 回写的 WriteControl 设定后不复原），
// 数据写必须每次显式重设，否则会继承 pong 留下的 10 秒绝对时间点——过期后所有
// 心跳/上报瞬间失败且心跳循环静默退出，连接退化为只剩控制帧的僵尸并被中间层回收。
func (c *Client) sendLocked(typ, id string, payload any) error {
	data, err := protocol.Encode(typ, id, payload)
	if err != nil {
		return err
	}
	_ = c.ws.SetWriteDeadline(time.Now().Add(writeTimeout))
	return c.ws.WriteMessage(websocket.TextMessage, data)
}

// onlinePullLoop 在线快照后台拉取：按心跳周期节拍拉取 GetUsersStats 并原子发布到内存，
// 心跳发送只读内存、不做任何 gRPC（见 stats.Collector.OnlineForHeartbeat）。把最长 3s 的
// 在线 RPC 从与计费采集/用户同步共用的锁里拆出去——xray API 慢不再拖慢计费采集、
// 也不再卡住消息循环（2026-09-25 重构，替代"心跳现场拉取"）。
func (c *Client) onlinePullLoop(ctx context.Context) {
	if c.Stats == nil {
		return
	}
	defer c.Stats.CloseOnline()
	ticker := time.NewTicker(c.effectiveHeartbeat())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-c.onlineReset:
			ticker.Reset(d)
			continue
		case <-ticker.C:
			// 进程不在时 OnlineMap 必为空，心跳路径会清零，不白拉（避免停机期空转）
			if c.Xray != nil && !c.Xray.IsRunning() {
				continue
			}
			c.Stats.RefreshOnlineOnce()
		}
	}
}

func (c *Client) heartbeatLoop(ctx context.Context, ws *websocket.Conn) {
	ticker := time.NewTicker(c.effectiveHeartbeat())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-c.heartbeatReset:
			ticker.Reset(d)
			continue
		case <-c.heartbeatKick:
			// 告警场景（xray 放弃自动拉起等）：立即发一帧，不等下一个周期
			if err := c.sendHeartbeat(); err != nil {
				log.Printf("agent: 心跳发送失败: %v（主动断开触发重连）", err)
				_ = ws.Close()
				return
			}
			ticker.Reset(c.effectiveHeartbeat())
		case <-ticker.C:
			if err := c.sendHeartbeat(); err != nil {
				// 写失败说明连接已坏：主动关闭唤醒阻塞中的读循环，让主循环立即重连，
				// 而不是留下一条只进不出的僵尸连接（读侧要等 ping 超时才会发现）
				log.Printf("agent: 心跳发送失败: %v（主动断开触发重连）", err)
				_ = ws.Close()
				return
			}
		}
	}
}

// metricsLoop 快车道：按指标周期发送整机实时资源指标。
// 在主控声明 metrics_split 或 telemetry_v2 时启动（见 connectAndServe）。写失败与心跳同策略：
// 主动断开唤醒读循环触发重连，而不是留下一条只进不出的僵尸连接。
func (c *Client) metricsLoop(ctx context.Context, ws *websocket.Conn) {
	// 旧 metrics_split 模式由本循环调用 SampleRates，退出时清理专用 gRPC 连接。
	if !c.telemetryV2.Load() && c.Stats != nil {
		defer c.Stats.CloseRate()
	}
	ticker := time.NewTicker(c.effectiveMetrics())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-c.metricsReset:
			ticker.Reset(d)
			continue
		case <-ticker.C:
			if err := c.sendMetrics(ctx); err != nil {
				log.Printf("agent: 实时指标发送失败: %v（主动断开触发重连）", err)
				_ = ws.Close()
				return
			}
		}
	}
}

// sendMetrics 组装并发送一帧实时资源指标。
func (c *Client) sendMetrics(ctx context.Context) error {
	if c.Collector == nil {
		return nil
	}
	snap := c.Collector.RealtimeSnapshot()
	m := protocol.MetricsPayload{
		CPU:         snap.CPU,
		RxRate:      snap.RxRate,
		TxRate:      snap.TxRate,
		RxBytes:     snap.RxBytes,
		TxBytes:     snap.TxBytes,
		NICCounters: toProtocolNICCounters(snap.NICCounters),
		TS:          time.Now().Unix(),
	}
	if snap.ConnOK {
		m.Conns = &protocol.ConnStatsPayload{
			TCPEstablished: snap.ConnTCPEstablished,
			TCPTotal:       snap.ConnTCPTotal,
			UDP:            snap.ConnUDP,
		}
	}
	if c.telemetryV2.Load() {
		// telemetry_v2：携带内存/磁盘绝对值；不发 user_rates（由 online 承载）、
		// boot_id（由 auth 交接）和 xray_running（由 auth + node_event 维护）。
		m.Mem = snap.Mem
		m.MemTotal = snap.MemTotal
		m.Disk = snap.Disk
		m.DiskTotal = snap.DiskTotal
	} else {
		// 旧 metrics_split 兼容模式：保留 xray_running / boot_id / user_rates。
		m.XrayRunning = c.Xray != nil && c.Xray.IsRunning()
		m.BootID = snap.BootID
		if c.Stats != nil {
			// 只读采样：自己的基线、自己的连接，不碰计费采集的 c.last（见 stats.SampleRates）。
			for _, r := range c.Stats.SampleRates(ctx) {
				m.UserRates = append(m.UserRates, protocol.UserRatePayload{Email: r.Email, Up: r.Up, Down: r.Down})
			}
		}
	}
	return c.send(protocol.MsgMetrics, "", m)
}

// onlineLoop 活跃用户遥测循环（telemetry_v2，默认 5s）：
// 同节拍串行刷新在线 IP 快照与采样每用户速率，保证同一帧内在线名单与速率口径一致。
// 0 用户时仍发送 {"online_users":0,"ts":...}，主控幂等清零。
func (c *Client) onlineLoop(ctx context.Context, ws *websocket.Conn) {
	if c.Stats != nil {
		defer c.Stats.CloseOnline()
		defer c.Stats.CloseRate()
	}
	// 建连后立即发一帧：第一时间同步在线名单并建立速率基线（首个 tick 即可产出速率）。
	if err := c.sendOnline(ctx); err != nil {
		log.Printf("agent: 活跃用户首帧发送失败: %v（主动断开触发重连）", err)
		_ = ws.Close()
		return
	}
	ticker := time.NewTicker(c.effectiveOnline())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-c.onlineLoopReset:
			ticker.Reset(d)
			continue
		case <-ticker.C:
			if err := c.sendOnline(ctx); err != nil {
				log.Printf("agent: 活跃用户遥测发送失败: %v（主动断开触发重连）", err)
				_ = ws.Close()
				return
			}
		}
	}
}

// sendOnline 组装并发送一帧 online 活跃用户遥测。
func (c *Client) sendOnline(ctx context.Context) error {
	xrayRunning := c.Xray != nil && c.Xray.IsRunning()
	p := protocol.OnlinePayload{
		OnlineUsers: 0,
		TS:          time.Now().Unix(),
	}
	if c.Stats != nil {
		if xrayRunning {
			c.Stats.RefreshOnlineOnceCtx(ctx)
			_, users := c.Stats.OnlineForHeartbeat(true)
			for _, u := range users {
				p.OnlineIPs = append(p.OnlineIPs, protocol.OnlineUserIPs{
					Email:      u.Email,
					IPs:        u.IPs,
					IPLastSeen: u.LastSeen,
				})
			}
			p.OnlineUsers = len(p.OnlineIPs)
			for _, r := range c.Stats.SampleRates(ctx) {
				p.UserRates = append(p.UserRates, protocol.UserRatePayload{
					Email: r.Email,
					Up:    r.Up,
					Down:  r.Down,
				})
			}
		} else {
			c.Stats.OnlineForHeartbeat(false)
			// 兜底：若 Xray 意外停机但内部事件尚未到达，5s 节拍内补触发一次状态事件检查（无变化零发帧）。
			c.TriggerNodeEvent()
		}
	}
	return c.send(protocol.MsgOnline, "", p)
}

// nodeEventLoop 节点状态事件循环（telemetry_v2）：
// 监听内部状态变化事件（nodeEventKick）并每 60s 做一次轻量本地哈希巡检（兜底外部改盘），
// 仅当状态相对上次已发送快照确实变化时才推送 MsgNodeEvent，稳态零流量。
func (c *Client) nodeEventLoop(ctx context.Context, ws *websocket.Conn, initial nodeState) {
	last := initial
	ticker := time.NewTicker(nodeEventCheckInterval)
	defer ticker.Stop()
	checkAndSend := func() bool {
		cur := c.snapshotNodeState()
		if cur == last {
			return true
		}
		if err := c.sendNodeEvent(cur); err != nil {
			log.Printf("agent: 节点状态事件发送失败: %v（主动断开触发重连）", err)
			_ = ws.Close()
			return false
		}
		last = cur
		return true
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.nodeEventKick:
			if !checkAndSend() {
				return
			}
		case <-ticker.C:
			if !checkAndSend() {
				return
			}
		}
	}
}

func (c *Client) sendNodeEvent(st nodeState) error {
	return c.send(protocol.MsgNodeEvent, "", protocol.NodeEventPayload{
		XrayRunning:   st.xrayRunning,
		XrayState:     st.xrayState,
		XrayLastError: st.xrayLastError,
		XrayErrorAt:   st.xrayErrorAt,
		XrayFailures:  st.xrayFailures,
		DiskHash:      st.diskHash,
		RunningHash:   st.runningHash,
		XrayVersion:   st.xrayVersion,
		TS:            time.Now().Unix(),
	})
}

// sendHeartbeat 组装并发送一帧心跳（含 xray 健康快照）。
// 主控声明 metrics_split 时只发慢字段（内存/磁盘/在线名单/版本/状态/配置哈希）；
// 实时字段（CPU/网速/连接数）挪到快车道，见 sendMetrics。
func (c *Client) sendHeartbeat() error {
	// CPU/网速的差分基线只允许一个写入方：快车道模式下心跳不碰它（取绝对值类指标），
	// 否则两个循环撞在同一毫秒时，后到的一方只有亚毫秒窗口，jiffy 量化会把 CPU 报成 100% 或 0%。
	if c.Collector == nil {
		return nil
	}
	var snap collector.Snapshot
	if c.metricsMode.Load() {
		snap = c.Collector.SystemSnapshot()
	} else {
		snap = c.Collector.RealtimeSnapshot()
	}
	xrayRunning := c.Xray != nil && c.Xray.IsRunning()
	onlineUsers := 0
	var onlineIPs []protocol.OnlineUserIPs
	// 在线快照由后台拉取循环按心跳周期刷新进内存，这里只读内存快照（零 RPC、
	// 零阻塞，与计费采集/用户同步的锁完全解耦，见 stats.Collector.OnlineForHeartbeat）。
	if c.Stats != nil {
		_, users := c.Stats.OnlineForHeartbeat(xrayRunning)
		for _, u := range users {
			onlineIPs = append(onlineIPs, protocol.OnlineUserIPs{Email: u.Email, IPs: u.IPs, IPLastSeen: u.LastSeen})
		}
		onlineUsers = len(onlineIPs)
	}
	hb := protocol.HeartbeatPayload{
		Mem:       snap.Mem,
		MemTotal:  snap.MemTotal,
		Disk:      snap.Disk,
		DiskTotal: snap.DiskTotal,
		// xray_running 两车道都发：主控靠它在心跳里判断「进程不在就清空在线名单」，
		// 缺字段会被反序列化成 false，慢帧一到就会把在线名单误清。
		XrayRunning: xrayRunning,
		OnlineUsers: onlineUsers,
		OnlineIPs:   onlineIPs,
		Version:     upgrade.Version,
		Caps:        append([]string(nil), agentCaps...),
		BootID:      snap.BootID,
		TS:          time.Now().Unix(),
	}
	// 连接数两车道都发：主控的服务器列表读的是 servers 表的三列（靠慢车道节流落库），
	// 快车道那份只用于内存快照，缺哪一个都会让某一侧停更。
	if snap.ConnOK {
		hb.Conns = &protocol.ConnStatsPayload{
			TCPEstablished: snap.ConnTCPEstablished,
			TCPTotal:       snap.ConnTCPTotal,
			UDP:            snap.ConnUDP,
		}
	}
	// 未协商快车道（旧主控）：实时字段整份留在心跳里，行为与拆分前逐字节一致。
	if !c.metricsMode.Load() {
		hb.CPU = snap.CPU
		hb.RxRate = snap.RxRate
		hb.TxRate = snap.TxRate
		hb.RxBytes = snap.RxBytes
		hb.TxBytes = snap.TxBytes
		hb.NICCounters = toProtocolNICCounters(snap.NICCounters)
	}
	// xray 起不来时把状态与原因带回主控（面板据此显示"为什么没起来"），
	// 成功启动后 Failures 归零、LastError 作为"最近一次失败"淡显保留。
	if c.Xray != nil {
		h := c.Xray.Health()
		hb.XrayState = h.State
		hb.XrayLastError = h.LastError
		hb.XrayFailures = h.Failures
		if !h.ErrorAt.IsZero() {
			hb.XrayErrorAt = h.ErrorAt.Unix()
		}
		// 配置对账：主控拿 running_hash 判断节点跑的是不是它以为的那份配置，
		// 拿 disk_hash 判断磁盘是否与它记录的一致（热更落盘会改 disk 不改 running）。
		hb.DiskHash, hb.RunningHash = c.Xray.Hashes()
		if v, ok := c.xrayVersion.Load().(string); ok {
			hb.XrayVersion = v
		}
		// 非 agent 拉起的 xray（手工启动）：其输出不经过 agent，日志不会进 xray.log。
		// 上报给主控，面板才能解释"节点为什么没有日志"。
		hb.XrayUnmanaged = c.Xray.UnmanagedPIDs()
	}
	return c.send(protocol.MsgHeartbeat, "", hb)
}

// TriggerNodeEvent 触发一次节点状态对比（有变化时立即推送 node_event）。
func (c *Client) TriggerNodeEvent() {
	if c.nodeEventKick == nil {
		return
	}
	select {
	case c.nodeEventKick <- struct{}{}:
	default: // 已有待处理的触发信号
	}
}

// TriggerHeartbeat 立即发一帧心跳（告警用：xray 放弃自动拉起时把原因尽快送达主控）。
// telemetry_v2 模式下自动路由为 TriggerNodeEvent。
func (c *Client) TriggerHeartbeat() {
	if c.telemetryV2.Load() {
		c.TriggerNodeEvent()
		return
	}
	if c.heartbeatKick == nil {
		return
	}
	select {
	case c.heartbeatKick <- struct{}{}:
	default: // 已有一帧待发
	}
}

func toProtocolNICCounters(src []collector.NICCounter) []protocol.NICCounter {
	if len(src) == 0 {
		return nil
	}
	out := make([]protocol.NICCounter, len(src))
	for i, c := range src {
		out[i] = protocol.NICCounter{Name: c.Name, RxBytes: c.RxBytes, TxBytes: c.TxBytes}
	}
	return out
}

func toProtocolNICInfos(src []collector.NICInfo) []protocol.NICInfo {
	if len(src) == 0 {
		return nil
	}
	out := make([]protocol.NICInfo, len(src))
	for i, n := range src {
		out[i] = protocol.NICInfo{
			Name:      n.Name,
			RxBytes:   n.RxBytes,
			TxBytes:   n.TxBytes,
			IsDefault: n.IsDefault,
			IsVirtual: n.IsVirtual,
			Selected:  n.Selected,
		}
	}
	return out
}

// 运行时设置的合法区间：过小会打爆 WS 与主控落库，过大失去近实时语义。
// 心跳与上报下限不同：心跳走主控纯内存路径（0 磁盘 I/O），可放开到 1s；
// 上报每轮触发 outbox 落盘 + 主控事务写库，3s 已是计费语义下的合理下限。
const (
	minHeartbeatInterval = 1 * time.Second
	minReportInterval    = 3 * time.Second
	// minMetricsInterval 快车道下限：主控纯内存消费、0 磁盘 I/O，可以比上报周期激进。
	minMetricsInterval = 1 * time.Second
	// minOnlineInterval 活跃用户遥测下限（2s，与主控 clamp 对齐）。
	minOnlineInterval   = 2 * time.Second
	maxSettingsInterval = 30 * time.Minute
)

func clampInterval(d, min time.Duration) time.Duration {
	if d < min {
		return min
	}
	if d > maxSettingsInterval {
		return maxSettingsInterval
	}
	return d
}

// effectiveReport 当前生效的上报周期（远程下发优先，agent.yaml 兜底）。
func (c *Client) effectiveReport() time.Duration {
	c.settingsMu.Lock()
	defer c.settingsMu.Unlock()
	if c.rtReport > 0 {
		return c.rtReport
	}
	return c.ReportInterval
}

// effectiveHeartbeat 当前生效的心跳周期（远程下发优先，agent.yaml 兜底）。
func (c *Client) effectiveHeartbeat() time.Duration {
	c.settingsMu.Lock()
	defer c.settingsMu.Unlock()
	if c.rtHeartbeat > 0 {
		return c.rtHeartbeat
	}
	return c.Heartbeat
}

// effectiveMetrics 当前生效的快车道周期（远程下发优先，agent.yaml 兜底，最后 3s）。
func (c *Client) effectiveMetrics() time.Duration {
	c.settingsMu.Lock()
	defer c.settingsMu.Unlock()
	if c.rtMetrics > 0 {
		return c.rtMetrics
	}
	if c.MetricsInterval > 0 {
		return c.MetricsInterval
	}
	return 3 * time.Second
}

// effectiveOnline 当前生效的活跃用户遥测周期（远程下发优先，其次 OnlineInterval，兜底 5s）。
func (c *Client) effectiveOnline() time.Duration {
	c.settingsMu.Lock()
	defer c.settingsMu.Unlock()
	if c.rtOnline > 0 {
		return c.rtOnline
	}
	if c.OnlineInterval > 0 {
		return c.OnlineInterval
	}
	return 5 * time.Second
}

// effectiveCollect 生效采集周期 = min(yaml 配置, 生效上报周期)，
// 防上报快于采集造成的增量粒度倒挂。
func (c *Client) effectiveCollect() time.Duration {
	cd := c.CollectInterval
	if r := c.effectiveReport(); r < cd {
		cd = r
	}
	return cd
}

// applyAgentSettings 应用主控下发的运行时设置并通知三个循环重建 ticker
// （远程设置仅当前会话生效，不写回 agent.yaml）。返回变更摘要（回执 data）。
func (c *Client) applyAgentSettings(p protocol.AgentSettingsPayload) string {
	c.settingsMu.Lock()
	var changed []string
	if p.ReportIntervalSec > 0 {
		d := clampInterval(time.Duration(p.ReportIntervalSec)*time.Second, minReportInterval)
		if d != c.rtReport {
			changed = append(changed, fmt.Sprintf("上报周期→%s", d))
		}
		c.rtReport = d
	}
	if p.HeartbeatIntervalSec > 0 {
		d := clampInterval(time.Duration(p.HeartbeatIntervalSec)*time.Second, minHeartbeatInterval)
		if d != c.rtHeartbeat {
			changed = append(changed, fmt.Sprintf("心跳周期→%s", d))
		}
		c.rtHeartbeat = d
	}
	if p.MetricsIntervalSec > 0 {
		d := clampInterval(time.Duration(p.MetricsIntervalSec)*time.Second, minMetricsInterval)
		if d != c.rtMetrics {
			changed = append(changed, fmt.Sprintf("实时指标周期→%s", d))
		}
		c.rtMetrics = d
	}
	if p.OnlineIntervalSec > 0 {
		d := clampInterval(time.Duration(p.OnlineIntervalSec)*time.Second, minOnlineInterval)
		if d != c.rtOnline {
			changed = append(changed, fmt.Sprintf("在线用户周期→%s", d))
		}
		c.rtOnline = d
	}
	c.settingsMu.Unlock()

	if p.NICInterfaces != nil && c.Collector != nil {
		if c.Collector.SetNICInterfaces(*p.NICInterfaces) {
			if len(*p.NICInterfaces) == 0 {
				changed = append(changed, "统计网卡→自动识别")
			} else {
				changed = append(changed, "统计网卡→"+strings.Join(*p.NICInterfaces, ","))
			}
		}
	}
	if len(changed) == 0 {
		return "设置无变更"
	}
	log.Printf("agent: 应用主控运行时设置: %s", strings.Join(changed, "，"))
	// 非阻塞通知对应循环重建 ticker（缓冲 1；循环忙时丢弃，下次下发兜底）
	if c.reportReset != nil {
		select {
		case c.reportReset <- c.effectiveReport():
		default:
		}
	}
	if c.collectReset != nil {
		select {
		case c.collectReset <- c.effectiveCollect():
		default:
		}
	}
	if c.heartbeatReset != nil {
		select {
		case c.heartbeatReset <- c.effectiveHeartbeat():
		default:
		}
	}
	if c.onlineReset != nil {
		select {
		case c.onlineReset <- c.effectiveHeartbeat():
		default:
		}
	}
	if c.onlineLoopReset != nil {
		select {
		case c.onlineLoopReset <- c.effectiveOnline():
		default:
		}
	}
	if c.metricsReset != nil {
		select {
		case c.metricsReset <- c.effectiveMetrics():
		default:
		}
	}
	return strings.Join(changed, "，")
}

// handle 处理主控指令并回执。
func (c *Client) handle(m *protocol.Message) {
	res := c.dispatch(m)
	if res == nil {
		return // 不认识的类型不回应
	}
	_ = c.send(protocol.MsgResult, m.ID, *res)
}

// dispatch 按消息类型处理指令，返回回执负载；未知类型返回 nil。
func (c *Client) dispatch(m *protocol.Message) *protocol.ResultPayload {
	switch m.Type {
	case protocol.MsgPushConfig:
		var p protocol.PushConfigPayload
		if err := m.PayloadTo(&p); err != nil {
			return &protocol.ResultPayload{OK: false, Error: "解析 push_config 失败"}
		}
		defer c.TriggerNodeEvent()
		if err := c.Xray.RestartWithConfig(p.ConfigJSON); err != nil {
			return &protocol.ResultPayload{OK: false, Error: err.Error()}
		}
		// 用户缓存不在这里重置：xray 已按新配置启动，重建缓存的钩子挂在 Proc.OnStarted 上
		// （冷更、回滚、自愈、探底、手动重启五条路径一次覆盖，见 stats.SeedUsers）。
		return &protocol.ResultPayload{OK: true, Data: "xray 已按新配置重启"}
	case protocol.MsgSyncUsers:
		var p protocol.SyncUsersPayload
		if err := m.PayloadTo(&p); err != nil {
			return &protocol.ResultPayload{OK: false, Error: "解析 sync_users 失败: " + err.Error()}
		}
		if c.Stats == nil {
			return &protocol.ResultPayload{OK: false, Error: "统计采集器未初始化"}
		}
		// 账期切换封账（审计 F3）：顺序不可颠倒——先按旧账期采集封账，再更新本地账期映射。
		// 统一互斥锁保护 Collect + accumulate + sealCycle + applyCycles，防止并发采集把旧流量打上新账期。
		if c.syncUserCycles(p.Users) {
			c.kickReport() // 封账批次尽快送达（不必等下一个上报周期）
		}
		// Xray v26.12.22（XTLS/Xray-core#7545）起 gRPC RemoveUser 会自动关闭被移除用户的全部活跃连接，
		// 无需再检测在线状态并重启 Xray 进程，直接走 gRPC 增量热更新。
		hotErr := c.Stats.SyncUsers(context.Background(), p.Users)
		// 热更顺带落盘（不变量 I2）：磁盘必须等于运行中配置的快照，否则节点重启
		// （自愈 / 开机 / 手动重启）会把用户集回退到上一次冷更。
		// 顺序不可颠倒：先热更（gRPC）后落盘——-test 比 gRPC 严格，先落盘会把
		// "热更得过、-test 不过"的内容留在磁盘上，节点一重启就起不来。
		// 但热更失败不等于配置非法：主控在磁盘偏离时会顺带下发整份配置，而偏离场景下
		// 运行中的结构对不上，handler not found 让热更必然失败（2026-11-15 迁移事故）。
		// 此时仍然尝试落盘：WriteConfigIfValid 自带 -test，通过就说明这份内容可以启动，
		// 磁盘先回到主控记录的内容，下一次冷推/重启即可加载，不再让偏离无限期挂着。
		// 落盘失败如实回执（OK=false）：用户已同步但磁盘没跟上，主控应当知道并能重试。
		if p.ConfigJSON != "" && c.Xray != nil {
			if werr := c.Xray.WriteConfigIfValid(p.ConfigJSON); werr != nil {
				if hotErr != nil {
					return &protocol.ResultPayload{OK: false, Error: "热更失败: " + hotErr.Error() + "；配置落盘失败: " + werr.Error()}
				}
				return &protocol.ResultPayload{OK: false, Error: "用户已同步，但配置落盘失败: " + werr.Error()}
			}
			c.TriggerNodeEvent()
		}
		if hotErr != nil {
			return &protocol.ResultPayload{OK: false, Error: hotErr.Error()}
		}
		return &protocol.ResultPayload{OK: true, Data: "用户列表同步成功（gRPC 动态调整）"}
	case protocol.MsgTrafficAck:
		// 主控流量批次落库回执（审计 F1）：只有 ok=true 才删本地批次。
		// 返回 nil 表示这不是「指令」，不回 result 帧。
		var p protocol.TrafficAckPayload
		if err := m.PayloadTo(&p); err != nil {
			return nil
		}
		if !p.OK {
			// 主控明确回绝（写库失败等）：解除「已发出」标记让下轮重试，错误文本仅供日志定位
			c.clearSent(p.BatchID)
			log.Printf("agent: 主控未确认流量批次 %s: %s（保留待重发）", p.BatchID, p.Error)
			return nil
		}
		hit, err := c.Outbox.Ack(p.BatchID)
		c.clearSent(p.BatchID)
		if err != nil {
			log.Printf("agent: 删除已确认批次失败 (batch=%s): %v（将重发，由主控去重吸收）", p.BatchID, err)
			return nil
		}
		if hit {
			if batches, entries := c.Outbox.Pending(); batches > 0 {
				log.Printf("agent: 流量批次 %s 已确认，发件箱剩余 %d 批（%d 条）", p.BatchID, batches, entries)
			} else {
				log.Printf("agent: 流量批次 %s 已确认，发件箱已清空", p.BatchID)
			}
		}
		return nil
	case protocol.MsgRestartXray:
		// 面板显式重启：清掉"已放弃自动拉起"的失败预算，重新给 xray 一次干净的机会
		defer c.TriggerNodeEvent()
		c.Xray.ResetFailures()
		if err := c.Xray.Restart(nil); err != nil {
			return &protocol.ResultPayload{OK: false, Error: err.Error()}
		}
		// 用户缓存同样由 Proc.OnStarted 重建（见 MsgPushConfig 分支）
		return &protocol.ResultPayload{OK: true, Data: "xray 已重启"}
	case protocol.MsgGetStatus:
		sd := protocol.StatusData{
			Caps: append([]string(nil), agentCaps...),
		}
		if c.Xray != nil {
			running, pid, startedAt, uptime := c.Xray.Status()
			sd.XrayRunning = running
			sd.Pid = pid
			sd.UptimeSec = uptime
			sd.ConfigPath = c.Xray.ConfigPath
			// 未托管实例（上一轮 agent 遗留、本轮未 spawn 过）没有启动时刻：留空比给零值好，
			// 否则前端会把它渲染成 0001-01-01。
			if !startedAt.IsZero() {
				sd.StartedAt = &startedAt
			}
			h := c.Xray.Health()
			sd.XrayState, sd.XrayLastError, sd.XrayFailures = h.State, h.LastError, h.Failures
			sd.DiskHash, sd.RunningHash = c.Xray.Hashes()
			sd.XrayBin = c.Xray.Bin
			sd.XrayUnmanaged = c.Xray.UnmanagedPIDs()
		}
		if v, ok := c.xrayVersion.Load().(string); ok {
			sd.XrayVersion = v
		}
		if c.Collector != nil {
			sd.NICs = toProtocolNICInfos(c.Collector.NICList())
			sd.BootID = c.Collector.BootID()
		}
		return &protocol.ResultPayload{OK: true, Data: sd}
	case protocol.MsgGetLogs:
		var p protocol.GetLogsPayload
		_ = m.PayloadTo(&p)
		logs, err := c.Xray.Logs(p.Lines)
		if err != nil {
			return &protocol.ResultPayload{OK: false, Error: "读取日志失败: " + err.Error()}
		}
		return &protocol.ResultPayload{OK: true, Data: logs}
	case protocol.MsgPushCert:
		return c.handlePushCert(m)
	case protocol.MsgPushCA:
		return c.handlePushCA(m)
	case protocol.MsgSyncCerts:
		return c.handleSyncCerts(m)
	case protocol.MsgUpgradeAgent:
		return c.handleUpgradeAgent(m)
	case protocol.MsgUpgradeXray:
		return c.handleUpgradeXray(m)
	case protocol.MsgAgentSettings:
		var p protocol.AgentSettingsPayload
		if err := m.PayloadTo(&p); err != nil {
			return &protocol.ResultPayload{OK: false, Error: "解析 agent_settings 失败: " + err.Error()}
		}
		return &protocol.ResultPayload{OK: true, Data: c.applyAgentSettings(p)}
	default:
		return nil
	}
}

// handleUpgradeAgent 面板触发的自升级：版本检查与下载/替换全部移入后台 goroutine
// 执行（外部网络请求可达数十秒至数分钟，绝不能阻塞 WebSocket 读循环导致心跳/pong
// 停摆被主控回收）。成功路径在回执刷出后延时触发重启。
func (c *Client) handleUpgradeAgent(m *protocol.Message) *protocol.ResultPayload {
	if c.Upgrade == nil {
		return &protocol.ResultPayload{OK: false, Error: "服务器未配置升级源（update.repo/mirror）"}
	}
	var p protocol.UpgradeAgentPayload
	_ = m.PayloadTo(&p)
	if !c.upgrading.CompareAndSwap(false, true) {
		return &protocol.ResultPayload{OK: false, Error: "升级正在进行中，请稍候"}
	}
	go c.runUpgrade(m.ID, p.Target, p.Force)
	return nil // 回执由 runUpgrade 在版本检查/下载/替换完成后发送
}

// runUpgrade 后台执行查询 → 下载 → sha256 校验 → 原子替换，随后先发回执再延时触发重启。
func (c *Client) runUpgrade(reqID, target string, force bool) {
	defer c.upgrading.Store(false)
	from := upgrade.CurrentVersion()

	report := func(phase, msg, errStr string) {
		p := protocol.UpgradeProgressPayload{
			Phase:   phase,
			Target:  target,
			Message: msg,
			Error:   errStr,
			TS:      time.Now().Unix(),
		}
		_ = c.send(protocol.MsgUpgradeProgress, "", p)
	}

	reply := func(res protocol.ResultPayload) {
		if err := c.send(protocol.MsgResult, reqID, res); err != nil {
			log.Printf("agent: upgrade_agent 回执发送失败: %v", err)
		}
	}

	report("checking", "正在查询目标版本...", "")
	target = strings.TrimSpace(target)
	if target != "" && !upgrade.TagPattern.MatchString(target) {
		errText := "目标版本号格式不正确: " + target
		report("failed", "目标版本号格式不正确", errText)
		reply(protocol.ResultPayload{OK: false, Error: errText})
		return
	}
	if target == "" {
		latest, err := c.Upgrade.Latest()
		if err != nil {
			errText := "查询最新版本失败: " + err.Error()
			report("failed", "查询最新版本失败", errText)
			reply(protocol.ResultPayload{OK: false, Error: errText})
			return
		}
		target = latest
	}

	cmp := upgrade.Compare(from, target)
	if !force && cmp >= 0 {
		report("success", fmt.Sprintf("已是最新版本 %s（远端 %s），无需升级", from, target), "")
		reply(protocol.ResultPayload{OK: true, Data: fmt.Sprintf("已是最新版本 %s（远端 %s）", from, target)})
		return
	}
	if force && cmp == 0 {
		// force + 同版本 = 重装：二进制损坏、被替换或需要重新落盘时用，继续走下载替换。
		report("checking", fmt.Sprintf("强制重装 agent %s", target), "")
	}

	action := "升级"
	switch {
	case cmp > 0:
		action = "回滚"
	case cmp == 0:
		action = "重装"
	}

	exe, err := os.Executable()
	if err != nil {
		errText := "获取自身路径失败: " + err.Error()
		report("failed", "获取自身路径失败", errText)
		reply(protocol.ResultPayload{OK: false, Error: errText})
		return
	}

	report("downloading", fmt.Sprintf("正在从 GitHub 下载版本 %s 二进制与校验和...", target), "")
	data, wantSum, err := c.Upgrade.Download(target)
	if err != nil {
		errText := "下载安装包失败: " + err.Error()
		report("failed", "下载安装包失败", errText)
		reply(protocol.ResultPayload{OK: false, Error: errText})
		return
	}

	report("verifying", "正在校验 sha256 完整性...", "")
	if !strings.EqualFold(wantSum, upgrade.Sha256Hex(data)) {
		errText := fmt.Sprintf("sha256 校验失败: 声明 %s 实际 %s", wantSum, upgrade.Sha256Hex(data))
		report("failed", "sha256 校验失败", errText)
		reply(protocol.ResultPayload{OK: false, Error: errText})
		return
	}

	report("replacing", "正在替换二进制文件...", "")
	if err := upgrade.ReplaceBinary(exe, data); err != nil {
		errText := "替换二进制失败: " + err.Error()
		report("failed", "替换失败", errText)
		reply(protocol.ResultPayload{OK: false, Error: errText})
		return
	}
	log.Printf("agent: 二进制已%s %s → %s（%s）", action, from, target, exe)

	if c.SelfRestart == nil {
		report("success", fmt.Sprintf("已%s %s → %s（手动模式，请手动重启 agent）", action, from, target), "")
		reply(protocol.ResultPayload{OK: true, Data: fmt.Sprintf("已%s %s → %s；当前为手动运行模式，请手动重启 agent 进程加载新版本", action, from, target)})
		return
	}

	report("restarting", fmt.Sprintf("已%s %s → %s，服务器正在重启…", action, from, target), "")
	reply(protocol.ResultPayload{OK: true, Data: fmt.Sprintf("已%s %s → %s，服务器正在重启", action, from, target)})
	// 回执已写出：延时 1 秒确保 TCP 缓冲区将回执刷至主控，再触发 systemctl restart 杀掉自己
	time.Sleep(1 * time.Second)
	if err := c.SelfRestart(); err != nil {
		log.Printf("agent: 自重启失败（新二进制已就位，可手动 systemctl restart xray-agent）: %v", err)
	}
}

// TriggerReconnect 主动断开当前长连接以触发指数退避外的立即重连（如 Xray 重启后向主控重新对齐用户）。
func (c *Client) TriggerReconnect() {
	c.writeMu.Lock()
	ws := c.ws
	c.writeMu.Unlock()
	if ws != nil {
		_ = ws.Close()
	}
}

// handlePushCert 证书下发：校验 PEM 匹配 → 原子落盘 → 回执。
func (c *Client) handlePushCert(m *protocol.Message) *protocol.ResultPayload {
	if c.CertsDir == "" {
		return &protocol.ResultPayload{OK: false, Error: "证书目录未配置"}
	}
	var p protocol.PushCertPayload
	if err := m.PayloadTo(&p); err != nil {
		return &protocol.ResultPayload{OK: false, Error: "解析 push_cert 失败: " + err.Error()}
	}
	if p.Domain == "" {
		return &protocol.ResultPayload{OK: false, Error: "缺少 domain"}
	}
	if err := certs.Write(c.CertsDir, p.Domain, p.CertPEM, p.KeyPEM); err != nil {
		return &protocol.ResultPayload{OK: false, Error: err.Error()}
	}
	return &protocol.ResultPayload{OK: true, Data: "证书已落盘 " + certs.SanitizeDomain(p.Domain)}
}

// handlePushCA CA 根证书下发：校验 IsCA → 原子落盘 <certs_dir>/ca/<id>.crt → 回执。
// 只有公钥进入节点，CA 私钥始终留在主控。
func (c *Client) handlePushCA(m *protocol.Message) *protocol.ResultPayload {
	if c.CertsDir == "" {
		return &protocol.ResultPayload{OK: false, Error: "证书目录未配置"}
	}
	var p protocol.PushCAPayload
	if err := m.PayloadTo(&p); err != nil {
		return &protocol.ResultPayload{OK: false, Error: "解析 push_ca 失败: " + err.Error()}
	}
	path, err := certs.WriteCA(c.CertsDir, p.ID, p.CertPEM)
	if err != nil {
		return &protocol.ResultPayload{OK: false, Error: err.Error()}
	}
	return &protocol.ResultPayload{OK: true, Data: path}
}

// handleSyncCerts 证书目录 GC：删除不再被任何入站引用的托管证书目录。
func (c *Client) handleSyncCerts(m *protocol.Message) *protocol.ResultPayload {
	if c.CertsDir == "" {
		return &protocol.ResultPayload{OK: false, Error: "证书目录未配置"}
	}
	var p protocol.SyncCertsPayload
	if err := m.PayloadTo(&p); err != nil {
		return &protocol.ResultPayload{OK: false, Error: "解析 sync_certs 失败: " + err.Error()}
	}
	removed, err := certs.SyncManaged(c.CertsDir, p.Domains)
	if err != nil {
		return &protocol.ResultPayload{OK: false, Error: err.Error()}
	}
	return &protocol.ResultPayload{OK: true, Data: removed}
}
