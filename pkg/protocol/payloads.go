package protocol

import "time"

// AuthPayload 节点认证（node_secret 不放入 URL，避免日志泄露）。
//
// telemetry_v2 起作为建连 ClientHello 顺带交接静态元数据与初始节点状态，主控认证通过即
// 写入内存与数据库，消除「上线瞬间 CAPusher/PushPending 早于首帧心跳」的竞态窗口。
// 所有扩展字段均为 omitempty，旧主控忽略未知字段、旧 agent 不发送。
type AuthPayload struct {
	NodeID        string    `json:"node_id"`
	Secret        string    `json:"secret"`
	Version       string    `json:"version,omitempty"`
	XrayVersion   string    `json:"xray_version,omitempty"`
	Caps          []string  `json:"caps,omitempty"`
	BootID        string    `json:"boot_id,omitempty"`
	NICs          []NICInfo `json:"nics,omitempty"`
	XrayRunning   *bool     `json:"xray_running,omitempty"`
	XrayState     string    `json:"xray_state,omitempty"`
	XrayLastError string    `json:"xray_last_error,omitempty"`
	XrayErrorAt   int64     `json:"xray_error_at,omitempty"`
	XrayFailures  int       `json:"xray_restart_failures,omitempty"`
	DiskHash      string    `json:"disk_hash,omitempty"`
	RunningHash   string    `json:"running_hash,omitempty"`
}

// HeartbeatPayload 心跳与节点状态（慢车道，默认 30s）。
//
// 2026-11-01 起按车道拆分：主控声明 CapMetricsSplit 时，CPU / RxRate / TxRate /
// RxBytes / TxBytes / Conns 改由 MetricsPayload 承载，本结构里这些字段不再填（旧主控
// 不会声明该能力，因此收到的仍是全集）。XrayRunning 是例外——两车道都填：主控靠它
// 判断「进程不在就清空在线名单」，缺字段会被反序列化成 false 而误清。
type HeartbeatPayload struct {
	CPU         float64         `json:"cpu"`                  // 百分比
	Mem         float64         `json:"mem"`                  // 已用内存（字节）
	MemTotal    float64         `json:"mem_total"`            // 总内存（字节）
	Disk        float64         `json:"disk"`                 // 已用磁盘（字节）
	DiskTotal   float64         `json:"disk_total"`           // 总磁盘（字节）
	XrayRunning bool            `json:"xray_running"`         // xray 是否在运行
	OnlineUsers int             `json:"online_users"`         // 在线用户数（当前活跃连接的去重用户）
	OnlineIPs   []OnlineUserIPs `json:"online_ips,omitempty"` // 每用户在线连接源 IP 快照（xray OnlineMap）
	RxRate      float64         `json:"rx_rate"`              // 实时速率（字节/秒）
	TxRate      float64         `json:"tx_rate"`
	RxBytes     uint64          `json:"rx_bytes"`          // 累计物理网卡接收字节
	TxBytes     uint64          `json:"tx_bytes"`          // 累计物理网卡发送字节
	Version     string          `json:"version,omitempty"` // agent 版本（旧 agent 不上报）
	// Caps 节点能力声明（agent→主控）：主控据此决定能否使用只在新 agent 上可行的配置形态。
	// 旧 agent 不发（nil）；旧主控忽略未知字段。当前声明 CapPushCA 与 CapSyncCerts。
	Caps []string `json:"caps,omitempty"`
	TS   int64    `json:"ts"` // unix 秒
	// 启动失败可观测性（2026-09-21）：xray 起不来时把状态与原因带回主控，
	// 面板不再只看到"未运行"却不知道为什么。旧主控忽略未知字段、旧 agent 不发（字段为空）。
	XrayState     string `json:"xray_state,omitempty"`            // running / restarting / failed / stopped
	XrayLastError string `json:"xray_last_error,omitempty"`       // 最近一次启动失败原因（已截断）
	XrayErrorAt   int64  `json:"xray_error_at,omitempty"`         // 该原因的观测时刻（unix 秒）
	XrayFailures  int    `json:"xray_restart_failures,omitempty"` // 连续启动失败次数
	// 配置对账（2026-09-21，旧主控忽略未知字段）：DiskHash = 磁盘配置内容哈希；
	// RunningHash = 本进程最后一次成功启动时那份配置的哈希（xray 只在启动时读一次配置，
	// 热更落盘只改磁盘、不改这个值）。主控拿 RunningHash 判断节点跑的是不是它以为的配置，
	// 拿 DiskHash 判断磁盘是否与它记录的一致。
	DiskHash    string `json:"disk_hash,omitempty"`
	RunningHash string `json:"running_hash,omitempty"`
	// XrayVersion 当前 xray 内核版本（如 "26.10.21"）。旧 agent 不填、旧主控忽略未知字段。
	// 节点在启动与内核替换后探测并缓存，心跳只读缓存，不额外起进程。
	XrayVersion string `json:"xray_version,omitempty"`
	// XrayUnmanaged 使用本节点配置路径、但不是 agent 拉起的 xray 进程 PID。
	// 这类进程的 stdout/stderr 不经过 agent 管道，日志不会出现在 get_logs 里
	// （面板上表现为"节点没日志"）。旧 agent 不填（nil）、旧主控忽略未知字段。
	XrayUnmanaged []int `json:"xray_unmanaged,omitempty"`
	// Conns 连接数快照（2026-11-01 新增，整机口径）。用指针区分「平台不支持/旧 agent 不上报」
	// 与「节点确实 0 连接」——旧 agent 不发该字段（nil），旧主控忽略未知字段。
	Conns *ConnStatsPayload `json:"conns,omitempty"`
	// BootID Linux 内核启动标识（/proc/sys/kernel/random/boot_id，仅真实开机重启时变化）。
	// 主控据此区分「真实重启归零」与「切网卡/滞后帧导致的数值回退」，防误判重启暴涨。
	BootID string `json:"boot_id,omitempty"`
	// NICs 本机探测到的网卡清单（不含 lo，供面板展示与多选覆盖）。
	// 当前实现由 AuthPayload 与 get_status（StatusData.NICs）上报，heartbeat 周期帧不重复携带。
	NICs []NICInfo `json:"nics,omitempty"`
	// NICCounters 已选网卡的逐口累计字节（未启用快车道时随心跳上报；启用快车道时由 MetricsPayload 承载）。
	NICCounters []NICCounter `json:"nic_counters,omitempty"`
}

// NICInfo 单张网卡信息（心跳上报，供面板展示与手动多选）。
type NICInfo struct {
	Name      string `json:"name"`
	RxBytes   uint64 `json:"rx_bytes"`
	TxBytes   uint64 `json:"tx_bytes"`
	IsDefault bool   `json:"is_default,omitempty"` // 是否为 IPv4/IPv6 默认路由出口网卡
	IsVirtual bool   `json:"is_virtual,omitempty"` // 是否判定为虚拟/隧道/容器网卡
	Selected  bool   `json:"selected,omitempty"`   // 当前是否纳入统计
}

// NICCounter 单张已选网卡的累计字节（供主控按单口独立差分）。
type NICCounter struct {
	Name    string `json:"name"`
	RxBytes uint64 `json:"rx_bytes"`
	TxBytes uint64 `json:"tx_bytes"`
}

// ConnStatsPayload 节点内核连接表快照。
//
// TCPTotal 不含 LISTEN；UDP 是绑定 socket 数而不是会话数（一条 QUIC socket 承载多会话）。
type ConnStatsPayload struct {
	TCPEstablished int `json:"tcp_established"`
	TCPTotal       int `json:"tcp_total"`
	UDP            int `json:"udp"`
}

// MetricsPayload 整机实时资源指标（节点→主控，默认 3s 一帧）。
//
// - 仅协商 CapMetricsSplit（旧快车道）：携带 CPU/网速/字节/连接数/xray_running/user_rates/boot_id/nic_counters；
// - 协商 CapTelemetryV2（遥测 v2）：携带 CPU/Mem/Disk/网速/字节/连接数/nic_counters，不再发送
//   user_rates（迁入 MsgOnline）、boot_id（迁入 AuthPayload+StatusData）与 xray_running（迁入 AuthPayload+MsgNodeEvent）。
// 本帧可丢：每一帧都是全量快照，主控就地覆盖，丢一帧只损失一个采样点。
type MetricsPayload struct {
	CPU         float64 `json:"cpu"`
	Mem         float64 `json:"mem,omitempty"`
	MemTotal    float64 `json:"mem_total,omitempty"`
	Disk        float64 `json:"disk,omitempty"`
	DiskTotal   float64 `json:"disk_total,omitempty"`
	RxRate      float64 `json:"rx_rate"`
	TxRate      float64 `json:"tx_rate"`
	RxBytes     uint64  `json:"rx_bytes"`
	TxBytes     uint64  `json:"tx_bytes"`
	XrayRunning bool    `json:"xray_running,omitempty"`
	// Conns 整机连接数（同 HeartbeatPayload.Conns）。nil = 平台不支持（非 Linux）。
	Conns *ConnStatsPayload `json:"conns,omitempty"`
	// UserRates 每（用户, 入站）的瞬时速率：仅旧 CapMetricsSplit 模式携带；
	// CapTelemetryV2 模式下迁入 OnlinePayload，与在线名单同周期同帧发出。
	UserRates []UserRatePayload `json:"user_rates,omitempty"`
	// BootID Linux 内核启动标识：仅旧模式携带；CapTelemetryV2 模式下由 AuthPayload 建连交接。
	BootID string `json:"boot_id,omitempty"`
	// NICCounters 已选网卡的逐口累计字节（供主控按单口独立差分，通常仅 1-2 项）。
	NICCounters []NICCounter `json:"nic_counters,omitempty"`
	TS          int64        `json:"ts"` // unix 秒
}

// OnlinePayload 活跃用户遥测（telemetry_v2，节点→主控，默认 5s 一帧）。
//
// OnlineUsers 不加 omitempty：无人在线时也必发 {"online_users":0,"ts":...}，
// 主控收到即幂等清零在线名单与每用户速率，避免丢帧导致界面残留幽灵在线用户。
type OnlinePayload struct {
	OnlineUsers int               `json:"online_users"`
	OnlineIPs   []OnlineUserIPs   `json:"online_ips,omitempty"`
	UserRates   []UserRatePayload `json:"user_rates,omitempty"`
	TS          int64             `json:"ts"`
}

// NodeEventPayload 节点 Xray 健康状态与配置对账事件（telemetry_v2，节点→主控）。
//
// 仅在状态/哈希/内核版本发生变化时立即推送，配合本地 60s 轻量哈希巡检（外部改盘兜底），
// 稳态零流量。承接崩溃/恢复审计报警、磁盘偏离冷推修复与 xray_running=false 即时清零在线名单。
type NodeEventPayload struct {
	XrayRunning   bool   `json:"xray_running"`
	XrayState     string `json:"xray_state,omitempty"`
	XrayLastError string `json:"xray_last_error,omitempty"`
	XrayErrorAt   int64  `json:"xray_error_at,omitempty"`
	XrayFailures  int    `json:"xray_restart_failures,omitempty"`
	DiskHash      string `json:"disk_hash,omitempty"`
	RunningHash   string `json:"running_hash,omitempty"`
	XrayVersion   string `json:"xray_version,omitempty"`
	TS            int64  `json:"ts"`
}

// UserRatePayload 单个统计键的瞬时速率（字节/秒，两帧累计计数器之差 ÷ 真实帧间隔）。
type UserRatePayload struct {
	Email string  `json:"email"` // u<uid>.i<iid>@panel.local
	Up    float64 `json:"up"`
	Down  float64 `json:"down"`
}

// OnlineUserIPs 单个用户当前活跃连接的去重源 IP（refcount 快照，连接断开即移除；
// 127.0.0.1/::1 不计入）。
type OnlineUserIPs struct {
	Email string   `json:"email"`
	IPs   []string `json:"ips,omitempty"`
	// IPLastSeen 每个 IP 最近一次建连/增连时刻（unix 秒，xray OnlineMap 的 lastSeen）。
	// 主控可用于展示「空闲多久」；旧主控忽略未知字段，旧 agent 不发。
	IPLastSeen map[string]int64 `json:"ip_last_seen,omitempty"`
}

// TrafficEntry 单条流量记录。两个维度互斥：
// 用户维度——Email 填邮箱（UserID=0 时主控按 Email 匹配用户），落 traffic_logs；
// 入站维度——Inbound 填入站 tag 且 Email 留空，主控仅累计 inbounds.up/down 冗余计数器
// （dashboard 节点流量占比/入站限额消费），不落用户流水防 KPI 双计（2026-09-01 接通）。
type TrafficEntry struct {
	UserID    uint64 `json:"user_id"`
	Email     string `json:"email,omitempty"`
	Inbound   string `json:"inbound,omitempty"`
	UpBytes   int64  `json:"up_bytes"`
	DownBytes int64  `json:"down_bytes"`
	// CycleID 账期 ID：本条增量所属的用户计费周期（主控经 sync_users 下发，节点在
	// **采集时刻**打标）。切换周期（购买/续费/重置）时主控递增该用户的 cycle_id 并立即
	// 推送新名单，节点据此把切换前已采集的增量按旧账期结算、切换后的按新账期——
	// 消费归属因此不再依赖上报时刻（Period），旧套餐消费不会落到新套餐头上（审计 F3）。
	// 0 = 未知（旧 agent 未打标 / 入站维度条目无用户账期）：主控回退按 period_start 归属。
	CycleID uint64 `json:"cycle_id,omitempty"`
}

// TrafficReportPayload 流量批量上报（P2 使用）。
type TrafficReportPayload struct {
	Entries []TrafficEntry `json:"entries"`
	Period  string         `json:"period"` // 上报周期起始，RFC3339
	// BatchID 批次唯一标识（UUID）：同一批数据重发必须复用同一 ID，主控据此去重
	// （审计 F2：小时桶 upsert 是加法，无批次去重时重发会翻倍计量）。
	// 空 = 旧 agent：主控不做去重、不回 ACK（维持旧行为）。
	BatchID string `json:"batch_id,omitempty"`
	// Seq 批次序号（跨重启单调递增）：与 BootID 合用于运维判缺口——同一 BootID 内 Seq
	// 跳号即节点侧丢了批次。不参与去重（去重键只有 BatchID）。
	Seq uint64 `json:"seq,omitempty"`
	// BootID 本次 agent 进程启动的随机标识：Seq 只在同一 BootID 内有缺口语义。
	BootID string `json:"boot_id,omitempty"`
}

// TrafficAckPayload 主控→节点：流量批次落库回执（审计 F1）。
// 节点只在收到 ok=true 后删除本地 outbox 中的该批次；未收到回执（主控写库失败、
// 主控崩溃、回执丢失、连接断开）时保留并重发，由主控侧 BatchID 去重兜住重复投递。
type TrafficAckPayload struct {
	BatchID string `json:"batch_id"`
	OK      bool   `json:"ok"`
	Error   string `json:"error,omitempty"`
}

// CapTrafficAck 主控能力：流量批次落库回执 + BatchID 去重（见 AuthOKPayload.Caps）。
const CapTrafficAck = "traffic_ack"

// CapMetricsSplit 主控能力：支持 metrics 快车道（2026-11-01）。
// 节点只在 auth_ok 里看到该能力时才把实时字段从心跳里摘出去单独发送；否则维持
// 「所有字段 30s 心跳」的旧行为——这是本次拆分唯一的回滚开关。
const CapMetricsSplit = "metrics_split"

// CapTelemetryV2 双向能力：启用遥测协议 v2（拆分 metrics / online / node_event，
// 静态元数据与初始状态随 auth 首帧交接，停发周期 heartbeat，由 WS Ping/Pong 保活）。
// Agent 在 auth.caps 与主控在 auth_ok.caps 同时声明时启用；主控移除该能力位即可无损回滚旧
// CapMetricsSplit / heartbeat 行为。
const CapTelemetryV2 = "telemetry_v2"

// CapPushCA 节点能力：支持 push_ca 把 CA 根证书落盘。
// 主控只有在节点心跳声明该能力后，才会把出站 TLS 验签写成
// certificates[].certificateFile（否则退回内联 PEM，保证旧 agent 可用）。
const CapPushCA = "push_ca"

// CapSyncCerts 节点能力：支持 sync_certs 清理不再被引用的托管证书目录。
// 主控只在节点声明该能力后下发 GC；旧 agent 忽略未知消息（不回帧），主控不会等它。
const CapSyncCerts = "sync_certs"

// AuthOKPayload 主控→节点：认证成功回执。
//
// Caps 声明主控支持的可选能力，是**双向兼容的关键**：节点只有在 Caps 里看到
// CapTrafficAck 时才进入「等回执才删批」模式。旧主控（回执只有 ok，无 caps）下节点
// 降级为发完即删——否则未确认批次会每轮重发，而旧主控小时桶 upsert 是加法且无批次去重，
// 同一批流量会被反复累加到用户账上。
type AuthOKPayload struct {
	OK   bool     `json:"ok"`
	Caps []string `json:"caps,omitempty"`
}

// HasCap 主控是否声明支持某能力（nil Caps = 旧主控）。
func (p AuthOKPayload) HasCap(cap string) bool {
	for _, c := range p.Caps {
		if c == cap {
			return true
		}
	}
	return false
}

// User 节点同步的用户信息。
type User struct {
	UUID  string `json:"uuid"`
	Email string `json:"email"`
	Flow  string `json:"flow,omitempty"`
	Level uint32 `json:"level,omitempty"`
	// 设备数限制字段已于 2026-10-27 下线（Xray 无按 IP/连接掐断能力，字段从未生效）；
	// 旧主控若仍下发 limit，新节点按未知字段忽略。
	// CycleID 该用户当前账期 ID（≥1）：节点收到与本地记录不同的值即视为发生周期切换，
	// 立刻做一次采集把切换前的增量按旧账期封账（见 TrafficEntry.CycleID）。
	// 0 = 旧主控未下发（节点不做切换处理，按未知账期上报）。
	CycleID uint64 `json:"cycle_id,omitempty"`
}

// SyncUsersPayload 全量用户同步负载（InboundTag -> []User）。
type SyncUsersPayload struct {
	Users map[string][]User `json:"users"`
	// ConfigJSON 可选：主控在节点处于「无待生效结构」时附带一份完整配置（= 运行中结构的
	// 快照 + 本帧用户集），节点在 gRPC 热更成功后把它落盘，让磁盘与运行中的用户集保持一致
	// （不变量 I2），节点重启不会把用户集回退到上一次冷更。
	//
	// 老 agent 忽略未知字段 ⇒ 自动退化成「只热更不落盘」，与旧行为一致，无需能力协商。
	// 顺序约定：节点必须先热更后落盘——-test 比 gRPC 严格，先落盘会把「热更得过、-test
	// 不过」的内容留在磁盘上，节点一重启就起不来。
	ConfigJSON string `json:"config_json,omitempty"`
}

// PushConfigPayload 下发 Xray 配置（P1 为完整 config JSON 透传，
// 模板生成器放 P3/P5）。
type PushConfigPayload struct {
	ConfigJSON string `json:"config_json"`
}

// GetLogsPayload 请求最近日志。
type GetLogsPayload struct {
	Lines int `json:"lines"`
}

// PushCertPayload 主控→节点：TLS 证书下发（agent 校验 PEM 匹配后落盘）。
type PushCertPayload struct {
	Domain  string `json:"domain"`
	CertPEM string `json:"cert_pem"`
	KeyPEM  string `json:"key_pem"`
}

// PushCAPayload 主控→节点：CA 根证书下发（只下发公钥，CA 私钥永不离开面板）。
// 节点落盘到 <certs_dir>/ca/<id>.crt；出站配置以 certificateFile 引用它做验签。
type PushCAPayload struct {
	ID      uint64 `json:"id"`
	Name    string `json:"name,omitempty"` // 仅用于日志/回执
	CertPEM string `json:"cert_pem"`
}

// SyncCertsPayload 主控→节点：证书目录 GC。Domains 是当前仍被引用的托管证书域名全集；
// 节点删除 <certs_dir> 下不在该集合中的托管证书目录（只删 push_cert 写出的布局，不碰其它文件）。
type SyncCertsPayload struct {
	Domains []string `json:"domains"`
}

// UpgradeAgentPayload 主控→节点：升级/回滚 agent 二进制。Target 为空 = 拉取最新 release；Force 为 true = 忽略版本高低强制覆盖（回滚）。
type UpgradeAgentPayload struct {
	Target string `json:"target,omitempty"`
	Force  bool   `json:"force,omitempty"`
}

// UpgradeProgressPayload 节点→主控：升级进度上报。
type UpgradeProgressPayload struct {
	Phase   string `json:"phase"` // starting | checking | downloading | verifying | replacing | restarting | failed | success
	Target  string `json:"target,omitempty"`
	Message string `json:"message"`
	Error   string `json:"error,omitempty"`
	TS      int64  `json:"ts"`
	// Kind 升级对象：空/agent（旧节点默认）| xray。旧主控忽略该字段，
	// 因此 agent 升级行为与既有语义完全一致。
	Kind string `json:"kind,omitempty"`
}

// UpgradeXrayPayload 主控→节点：替换 xray 内核二进制。
// Target 为空 = 由节点查询 XTLS/Xray-core 最新 release；Force 为 true 时允许降级/同版本强制重装。
type UpgradeXrayPayload struct {
	Target string `json:"target,omitempty"`
	Force  bool   `json:"force,omitempty"`
}

// AgentSettingsPayload 主控→节点：运行时设置（连接建立与设置保存时下发，仅当前会话生效，
// 不写回 agent.yaml；字段为 0 表示保持现状）。agent.yaml 仍是主控未下发时的兜底。
type AgentSettingsPayload struct {
	ReportIntervalSec    int `json:"report_interval_sec,omitempty"`    // 流量上报周期（秒）
	HeartbeatIntervalSec int `json:"heartbeat_interval_sec,omitempty"` // 状态心跳周期（秒）
	// MetricsIntervalSec 快车道实时指标周期（秒，2026-11-01）。旧 agent 忽略未知字段，
	// 继续按 yaml 的 metrics_interval（默认 3s）跑；0 = 保持现状。
	MetricsIntervalSec int `json:"metrics_interval_sec,omitempty"`
	// OnlineIntervalSec 在线用户与每用户速率上报周期（秒，telemetry_v2，默认 5s，clamp 2s–30m）。
	// 0 = 保持现状；旧 agent 忽略未知字段。
	OnlineIntervalSec int `json:"online_interval_sec,omitempty"`
	// NICInterfaces 手动指定统计的网卡名列表：nil = 保持现状；空切片 [] = 切回自动识别
	// （IPv4+IPv6 默认路由并集，排除隧道/虚拟网卡）；非空切片 = 仅统计列表中的网卡。
	NICInterfaces *[]string `json:"nic_interfaces,omitempty"`
}

// ResultPayload 指令回执（id 回填请求 ID）。
type ResultPayload struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
	Data  any    `json:"data,omitempty"`
}

// StatusData Agent 返回的完整状态。
type StatusData struct {
	XrayRunning bool       `json:"xray_running"`
	Pid         int        `json:"pid,omitempty"`
	UptimeSec   int64      `json:"uptime_sec,omitempty"`
	ConfigPath  string     `json:"config_path,omitempty"`
	StartedAt   *time.Time `json:"started_at,omitempty"` // 未托管实例（上一轮 agent 遗留）无此值
	// XrayVersion 当前 xray 内核版本（旧 agent 不填，旧主控忽略未知字段）
	XrayVersion string `json:"xray_version,omitempty"`
	// XrayBin 当前 xray 可执行文件路径
	XrayBin string `json:"xray_bin,omitempty"`
	// 启动失败可观测性（2026-09-21，旧主控忽略未知字段）
	XrayState     string `json:"xray_state,omitempty"`
	XrayLastError string `json:"xray_last_error,omitempty"`
	XrayFailures  int    `json:"xray_restart_failures,omitempty"`
	// 配置对账（2026-09-21，旧主控忽略未知字段）：DiskHash = 磁盘上配置内容的 SHA-256；
	// RunningHash = 本进程最后一次成功启动时那份配置的 SHA-256。两者不一致 = 磁盘被改过
	// 但没重启（xray 只在启动时读一次配置，运行中改盘上文件对它零影响）；主控再拿
	// RunningHash 与它记录的已生效内容比对，即可判断节点跑的是不是它以为的那份配置。
	DiskHash    string `json:"disk_hash,omitempty"`
	RunningHash string `json:"running_hash,omitempty"`
	// 以下字段由 telemetry_v2 迁入按需拉取（get_status），避免高频心跳重复传输：
	NICs          []NICInfo `json:"nics,omitempty"`
	XrayUnmanaged []int     `json:"xray_unmanaged,omitempty"`
	BootID        string    `json:"boot_id,omitempty"`
	Caps          []string  `json:"caps,omitempty"`
}
