# XPanel-Node 节点通信协议

> 主控（XPanel）与节点 Agent 之间的 WSS 长连接协议说明书。
> **代码是强契约**：消息常量与载荷结构定义于 `pkg/protocol/`（本仓库，master 经 go.mod 引入）。
> 本文档是人类可读参考；演进规则：**只增不删、新字段 omitempty、先发 agent 再发 master**。

## 1. 传输与帧格式

- 传输：WebSocket。生产由**用户自备的反代**终止 TLS（节点连 `wss://`，主控 WS 网关端口恒监听明文 `ws://`）。
  主控的 compose 不含反代，只提供 `Caddyfile` 参考模板。
- 端点：对外路径为 `<面板域名>/node/ws`（三监听模型，2026-08-25 起；反代把 `/node/ws` 分流到主控的独立 WS 端口，
  默认 18082）。主控侧该端口内**任意路径**都交给 WS 网关，路径由反代裁决。
- 帧：JSON 文本帧，统一信封：

```json
{ "type": "<消息类型>", "id": "<请求ID，可空>", "payload": { ... } }
```

- 请求-响应通过 `id` 配对：主控下发的指令带 `id`，节点回 `result` 帧回填同一 `id`。

## 2. 认证握手

1. 节点连接后**首条消息必须是 `auth`**，payload 必填 `{"node_id": "...", "secret": "..."}`。
   连接 URL 会附带 `?node_id=<id>`（便于反代/主控侧观测与路由），身份校验仍只认首帧 `auth` 的载荷。
   `telemetry_v2` 起节点会在 `auth` 首帧同时携带静态元数据与初始节点状态（`version`、`xray_version`、`caps`、`boot_id`、`nics`、`xray_running`、`xray_state`、`xray_last_error`、`xray_error_at`、`xray_restart_failures`、`disk_hash`、`running_hash`，均为 `omitempty`），主控认证通过即写入内存与数据库，消除上线瞬间 `CAPusher`/`PushPending` 与首帧心跳之间的竞态窗口；旧主控自动忽略未知字段。
2. 主控应答帧类型为 `auth_ok`（成功）或 `bad_auth`（失败，payload 为 result 结构，`error` 含原因）。
   节点等待 `auth_ok` 有 10s 读超时，超时即视为认证失败并断开重连。
3. `auth_ok` 载荷为 `{"ok": true, "caps": [...]}`，`caps` 声明主控支持的可选能力
   （当前 `traffic_ack`、`metrics_split` 与 `telemetry_v2`）。
   - 含 `telemetry_v2`：节点进入遥测 v2 模式——停发周期 `heartbeat`（连接保活交给 WS Ping/Pong 54s/60s），按 `metrics`（整机实时资源，默认 3s）、`online`（活跃用户与每用户速率，默认 5s）、`node_event`（状态/哈希变化事件 + 本地 60s 巡检有变才发）三条独立信道运行，低频排障字段（`nics`/`xray_unmanaged`/`boot_id`/`caps`）走 `get_status` 按需拉取。Agent 也会在 `auth.caps` 中声明 `telemetry_v2`，但仅当主控 `auth_ok.caps` 同样下发 `telemetry_v2` 时双方才切入 v2，确保主控去掉该能力位即可无损回滚。
   - 不含 `telemetry_v2`：完整回退旧 `metrics_split` / `heartbeat` 行为；**旧主控只有 `{"ok": true}`**，节点据此同时将流量投递降级为「发完即删」（见 §5）。
4. 认证失败主控立即关闭连接。`secret` 不放 URL/query，避免日志泄露。

## 3. 消息类型

> **已删除（2026-11-16，agent v0.3.x）**：`setup_internal_account` / `rotate_internal_account` /
> `internal_uuid_report` 三条消息连同 payload（`SetupInternalAccountPayload` / `SetupInternalResult` /
> `InternalUUIDReportPayload`）与 agent 侧内部账户存储一并移除。它们只服务于已退役的 relay 入站
> 内部账号模型，主控自该模型下线后从未发送。旧主控（≤ v0.2.2）即使发送也只会被 agent 当作未知消息
> 静默丢弃（dispatch 的 default 分支），不发回执。

### 节点 → 主控

| type | payload | 说明 |
|---|---|---|
| `auth` | AuthPayload | 首条认证消息（见 §2）；新 agent 同时携带静态元数据、网卡清单与初始 Xray 状态/哈希 |
| `metrics` | MetricsPayload | **整机实时资源指标**：默认 **3s**（主控 `agent_metrics_interval`，下限 2s）。`telemetry_v2` 下携带 CPU / 内存 / 磁盘 / 网速 / 累计字节 / 连接数 / `nic_counters`（移除 `user_rates`、`boot_id`、`xray_running`）；旧 `metrics_split` 模式下保持原字段集合。每一帧都是全量快照、可丢，主控就地覆盖 |
| `online` | OnlinePayload | **活跃用户遥测（`telemetry_v2`）**：默认 **5s**（主控 `agent_online_interval`，下限 2s）。同一帧内按同节拍携带 `online_users`（无 `omitempty`，0 也必发以幂等清零）、`online_ips` 与 `user_rates` |
| `node_event` | NodeEventPayload | **节点状态与哈希事件（`telemetry_v2`）**：仅当 `xray_running`/`xray_state`/`xray_last_error`/`xray_restart_failures`/`disk_hash`/`running_hash`/`xray_version` 相对上次发送发生变化时立即推送，辅以本地 60s 轻量巡检兜底外部改盘，稳态零流量 |
| `heartbeat` | HeartbeatPayload | **兼容回退心跳**（仅未协商 `telemetry_v2` 时发送；主控默认下发 5s，agent.yaml 兜底 30s）。`telemetry_v2` 模式下停发 |
| `traffic_report` | TrafficReportPayload | 流量批量上报（主控默认下发 **30s**，下限 5s）。带 `batch_id` 的批次，主控落库后回 `traffic_ack` |
| `result` | ResultPayload | 指令回执，`id` 回填请求 ID |
| `upgrade_progress` | UpgradeProgressPayload | agent / xray 升级进度状态上报（阶段流式通知，2026-09-03 新增） |

### 主控 → 节点

| type | payload | 说明 |
|---|---|---|
| `push_config` | PushConfigPayload | 下发完整 Xray 配置 JSON（先 `xray -test` 后落盘，失败自动回滚） |
| `sync_users` | SyncUsersPayload | 全量用户同步（gRPC AlterInbound 热更新，不重启 xray） |
| `restart_xray` | — | 重启 xray 进程 |
| `get_status` | — | 查询完整状态，回 `result`（data 为 StatusData） |
| `get_logs` | GetLogsPayload | 拉取最近日志，回 `result`（data 为日志文本） |
| `push_cert` | PushCertPayload | TLS 证书下发（agent 校验 PEM 匹配后落盘） |
| `push_ca` | PushCAPayload | CA 根证书下发（只有公钥，落盘 `<certs_dir>/ca/<id>.crt`；出站配置以 `certificateFile` 引用）。**旧 agent 会静默丢弃且不回帧**——主控必须先看节点心跳 `caps` 是否含 `push_ca`，未声明时退回内联 PEM |
| `sync_certs` | SyncCertsPayload | 证书目录 GC：主控下发当前仍被引用的域名全集，节点删除 `<certs_dir>` 下不在集合中的托管证书目录（只删含 `fullchain.pem` 的 `push_cert` 布局，不碰 `ca/` 与人工文件）。需节点声明 `sync_certs` 能力 |
| `upgrade_agent` | UpgradeAgentPayload | 触发 agent 自升级到最新 release（见 §5 时序），回 `result`（data 为升级结果文本） |
| `upgrade_xray` | UpgradeXrayPayload | 替换节点上的 **xray 内核**二进制（停 xray → 校验 → 替换 → 拉起，失败用 `.prev` 回滚），回 `result`（data 为结果文本） |
| `agent_settings` | AgentSettingsPayload | 下发运行时设置（连接建立与设置保存时；0=不变），回 `result`（data 为变更摘要） |
| `traffic_ack` | TrafficAckPayload | 流量批次落库回执（`{batch_id, ok, error?}`）。节点收到 `ok=true` 才删本地发件箱中的该批次；未收到（写库失败/主控崩溃/回执丢失/连接断开）则保留重发，重复投递由主控按 `batch_id` 去重吸收。非指令，不回 `result` |

## 4. 载荷结构

```go
AuthPayload        { node_id, secret,
                     version?, xray_version?, caps?, boot_id?, nics?,
                     xray_running?, xray_state?, xray_last_error?, xray_error_at?,
                     xray_restart_failures?, disk_hash?, running_hash? }
                     // telemetry_v2 建连首帧交接静态元数据与初始状态；扩展字段均 omitempty，旧主控忽略
MetricsPayload     { cpu, mem?, mem_total?, disk?, disk_total?,
                     rx_rate, tx_rate, rx_bytes, tx_bytes,
                     xray_running?, // 仅旧 metrics_split 模式携带
                     conns?,        // ConnStatsPayload { tcp_established, tcp_total, udp }
                     user_rates?,   // 仅旧 metrics_split 模式携带；telemetry_v2 迁入 OnlinePayload
                     boot_id?,      // 仅旧模式携带；telemetry_v2 迁入 AuthPayload + StatusData
                     nic_counters?, // 已选网卡逐口累计字节 NICCounter[]（供主控按单口独立差分）
                     ts }           // unix 秒
OnlinePayload      { online_users,  // 必带（无 omitempty），0 也发送用于幂等清零
                     online_ips?,   // OnlineUserIPs { email, ips, ip_last_seen? }[]
                     user_rates?,   // UserRatePayload { email, up, down }[]
                     ts }           // unix 秒
NodeEventPayload   { xray_running, xray_state?, xray_last_error?, xray_error_at?,
                     xray_restart_failures?, disk_hash?, running_hash?, xray_version?,
                     ts }           // unix 秒；状态/哈希/内核版本变化即推 + 本地 60s 巡检有变才推
HeartbeatPayload   { cpu, mem, mem_total, disk, disk_total, xray_running,
                     online_users, online_ips?,  // 仅旧模式（无 telemetry_v2）发送
                     rx_rate, tx_rate, rx_bytes, tx_bytes,
                     version?, caps?, conns?, boot_id?, nic_counters?, ts }
// conns: ConnStatsPayload { tcp_established, tcp_total, udp } —— 节点整机内核连接表读数。
// tcp_total 不含 LISTEN（含 TIME_WAIT 等残留）；udp 是绑定 socket 数而不是会话数。
// 字段缺省（nil）= 采集不了/未上报，与「确实 0 连接」区分，主控据此决定是否展示。
// online_ips: OnlineUserIPs { email, ips, ip_last_seen? }[] —— xray GetUsersStats 快照，
// 仅含当前有活跃连接的用户；连接断开即移除（refcount，无宽限期）。
// 前提：主控下发配置的 policy.levels.0.statsUserOnline = true（模板已默认开启）。
// user_rates: { email, up, down } —— email 是统计键 u<uid>.i<iid>@panel.local（自带
// 用户与入站两维，主控反解归属）；up/down 单位字节/秒，按「两次采样的真实间隔」折算。
// 计数器新出现或 xray 重启归零的那一帧记 0 并重建基线，不会出现负值/历史总量尖峰。
// 采样是只读的独立链路，不消费计费基线（那会让流量少记）。
// 能力位：auth_ok.caps 里的 telemetry_v2（优先）与 metrics_split（旧快车道）。
// 回滚方式 = 主控不声明 telemetry_v2，节点自动退回旧 metrics_split / heartbeat 行为。
TrafficReportPayload { entries: TrafficEntry[], period,
                     batch_id?, seq?, boot_id? }
                     // period: RFC3339 上报时刻（**不是**消费区间，归属不依赖它）
                     // batch_id: 批次 UUID，重发复用同一 ID —— 主控去重键（缺失 = 旧 agent，不做去重）
                     // seq/boot_id: 批次序号 + 本次进程启动标识，仅供运维判缺口（同 boot_id 内 seq 跳号 = 丢批次）
TrafficEntry       { user_id, email?, inbound?, up_bytes, down_bytes, cycle_id? }
                     // cycle_id: 账期 ID（≥1），节点在**采集时刻**打标；主控据此归属计费周期。
                     // 0/缺失 = 未知（旧 agent / 入站维度条目），主控回退按上报时刻的小时桶归属
TrafficAckPayload  { batch_id, ok, error? }   // 主控→节点：落库回执，ok=true 才删本地批次
User               { uuid, email, flow?, level?, limit?, cycle_id? }
                     // cycle_id: 该用户当前账期 ID。节点收到与本地记录不同的值即视为发生周期切换，
                     // 立刻采集一次把切换前的增量按**旧账期**封账，此后采集的才按新账期
SyncUsersPayload   { users: { "<inbound_tag>": User[] } }
PushConfigPayload  { config_json }                 // 完整 xray 配置 JSON 字符串
GetLogsPayload     { lines }
PushCertPayload    { domain, cert_pem, key_pem }
PushCAPayload      { id, name?, cert_pem }     // CA 仅公钥；落盘 <certs_dir>/ca/<id>.crt
SyncCertsPayload   { domains: string[] }       // 证书 GC：保留的托管证书域名全集（空 = 清空全部托管目录）
UpgradeAgentPayload { target?, force? }       // target: 空 = 拉取最新 release; force: 强制安装/允许旧版本回滚
UpgradeProgressPayload { phase, target?, message, error?, ts }
                     // phase: starting/checking/downloading/verifying/replacing/restarting/failed/success
AgentSettingsPayload { report_interval_sec?, heartbeat_interval_sec?, metrics_interval_sec?,
                       online_interval_sec?, nic_interfaces? }
                    // 秒；0=不变；clamp 区间：report 3s–30min（主控 5s 起）、metrics 1s–30min（主控 2s 起）、
                    // online 2s–30min（默认 5s）、heartbeat 1s–30min（仅兼容旧 agent）。仅当前会话生效
                    // （不写回 agent.yaml）。
                    // nic_interfaces: 省略(nil)=保持现状；[] = 自动识别（IPv4+IPv6 默认路由并集，
                    // 排除虚拟/隧道网卡）；["eth0",...] = 仅统计指定网卡。
ResultPayload      { ok, error?, data? }
StatusData         { xray_running, pid?, uptime_sec?, config_path?, started_at?,
                     xray_version?, xray_bin?,
                     xray_state?, xray_last_error?, xray_restart_failures?,
                     disk_hash?, running_hash?,
                     nics?, xray_unmanaged?, boot_id?, caps? }
                     // xray_state: running / restarting / failed / stopped（2026-09-21 新增）
                     // failed = 连续启动失败达上限、已停止自动拉起（等慢探底自愈或面板「重启 Xray」）
                     // started_at 缺省 = 未托管实例（上一轮 agent 遗留、本轮未 spawn 过），此时 uptime_sec 为 0
                     // disk_hash: 磁盘配置文件 SHA-256; running_hash: 运行中实例生效配置 SHA-256
                     // nics / xray_unmanaged / boot_id / caps: telemetry_v2 起按需随 get_status 拉取
```

## 5. 时序

- **心跳**：默认 30s 一次。主控落 `last_seen_at` + `status=1` + `agent_version`（有上报时），并写 `node_reports` 供仪表盘趋势。
  **xray 启动失败可观测性**（2026-09-21）：xray 起不来时，节点把状态与原因（退出码 + xray 自身 stderr
  摘要）随心跳回传，主控落 `servers.xray_state / xray_last_error / xray_error_at / xray_failures`，
  面板直接显示为什么没起来（旧 agent 不发这些字段，主控保持已有值不覆盖）。
  **启动成功判据**：spawn 成功 **且** 进程活过就绪窗口（800ms）——`xray -test` 只做配置解析、
  不绑定端口，所以「过 -test」不代表能跑（实机事故：caddy 占 443，`-test` 打印 Configuration OK.
  而 `run` 秒死 `failed to listen TCP on 443 ... bind: address already in use`）。
  **停止永无止境的重启**：连续启动失败按 2s→4s→…→60s 退避，达 8 次即放弃自动拉起（状态 `failed`）
  并在跃迁时记一条 `system` 审计（`servers.xray_start_failed`；恢复时 `servers.xray_recovered`）作为报警。
  放弃后每 10 分钟慢探底一次：探底失败不增失败计数、不重复告警（面板数字停在放弃那一刻），
  探底成功即自动回到 `running`（环境类故障修好后无需人工介入）。
  恢复途径：慢探底自愈 / 面板「重启 Xray」/ 重新下发配置（后两者立即重置失败预算）。
  **同内容冷却**：主控每 2 分钟补推一次待推送配置，而每次应用都要先停掉正在服务的 xray
  （失败还要回滚重启一次）。因此"过了 -test 却起不来"的配置在应用失败后进入 5 分钟冷却，
  冷却内主控重推同一份内容会被直接拒绝（`ok=false`，附冷却说明）且**不碰运行中的进程**；
  冷却过后自动放行重试，换一份内容或管理员「重启 Xray」也会立即放行。
- **流量上报**：默认 60s 一次，主控落 `traffic_logs` 并按周期聚合。
  **至少一次投递 + 主控去重**（v0.1.14+）：采集到的增量先落盘成不可变批次（`outbox_path`，默认
  `/etc/xray-agent/traffic_outbox.json`），上报后等 `traffic_ack`，只有 `ok=true` 才删批。主控把
  「批次去重记录 + 流量写入」放在同一事务，提交后才回执，因此
  写库失败 / 主控崩溃 / 回执丢失 / 连接断开 都不会丢数据；重发由主控按 `batch_id` 去重。
  投递节奏受三条规则约束，都是为了**不重复计量**（旧主控小时桶 upsert 是加法）：
  同一批在**同一条连接上只发一次**（发出即标记，等回执）；主控回 `ok=false` 立即解锁、下轮重试；
  连接重建后清空标记，未确认批次在新连接上重发一次（回执可能随旧连接丢失）。
  重连后立即补发积压，不必等下一个上报周期。
  未声明 `traffic_ack` 能力的主控（旧版本）下**不等回执、发完即删**（批次号照发，旧主控忽略未知字段）——
  与旧 agent 的投递语义一致。此时发件箱只提供「重启不丢未发送数据」，不再提供至少一次投递。
- **账期切换**：主控在购买/续费/重置时递增该用户 `cycle_id` 并立即推送 `sync_users`（经 OrderPaidEvent）。
  节点发现某用户账期变化时**先按旧账期采集一次**（封账），再更新本地账期映射——顺序不可颠倒，
  否则切换前的消费会被打上新账期。分割点在收到新名单的瞬间（≈切换时刻 + 推送延迟），
  比按上报周期切分精确得多。节点离线期间发生的切换只能等重连后收到新名单才知道，
  这段时间的增量归旧账期（少计新套餐，方向安全，不会超收）。
- **配置下发**：`push_config` → 节点 `xray -test` 校验 → 落盘 → 重启 xray → `result` 回执（失败自动回滚旧配置）。
- **用户热更新**：`sync_users` → gRPC AlterInbound 增删用户（不重启 xray）→ `result` 回执。
- **自升级**：`upgrade_agent` → 节点后台执行自升级，并在各阶段主动上报 `upgrade_progress`（checking → downloading → verifying → replacing → restarting / failed / success），主控实时缓存并暴露给面板步骤条展示；替换完成后**先发 `result` 回执再重启**（systemd 服务内 `systemctl restart` 会终止本进程，若等重启完成再回执则回执永远发不出去）。主控侧等待回执超时用 5 分钟长超时。
- **断线重连**：节点指数退避重连（上限默认 60s）；主控侧离线期间的配置变更在重连后自动补推。
- **运行时设置**：主控在节点连接建立与设置保存时下发 `agent_settings`，节点动态重建采集/上报/心跳 ticker
  （生效采集周期 = min(agent.yaml, 生效上报周期)，防上报快于采集的粒度倒挂）。未收到下发时按 agent.yaml 兜底；
  不支持该指令的旧 agent 静默忽略（不回应，主控侧回执超时忽略即可）。

## 6. 版本兼容

- 主控与 agent 各自独立发版（agent tag 即发布版本，如 `v0.1.0`）。
- 兼容策略：协议**只增不删**；新增字段必须 `omitempty`；旧 agent 可连新主控（缺省字段走主控默认值/保留旧值）。
- 流量投递确认与账期归属（v0.1.14）双向降级：
  - 旧 agent（不带 `batch_id`）→ 主控不去重、不回 `traffic_ack`，落库与归属按旧规则（按上报时刻的小时桶）；
  - 旧主控（`auth_ok` 无 `caps`、不认 `traffic_ack`、`sync_users` 不带 `cycle_id`）→ 节点经能力协商
    判定后**降级为发完即删**（不落批次、不重发，投递语义与旧 agent 一致，因此不会重复计量）；
    `cycle_id` 缺失（0）时节点不做账期切换处理，条目按未知账期上报、主控回退按上报时刻归属。
    代价只是失去「至少一次投递」与账期精确切分，**不产生错误计费**。
  - 结论：**升级顺序不构成数据风险，可任意先后**。仍建议先升主控再升 agent——先升主控才能让新
    agent 一上来就拿到回执与账期归属，否则新 agent 会先按降级路径跑一段（数据正确但粒度退化为旧口径）。
- `upgrade_agent` 于面板端触发（服务器页「升级」）；不支持该指令的旧 agent 收到后不回应，主控侧表现为等待回执超时。节点侧 CLI `xray-agent upgrade` 主动拉取升级仍然保留，两条路径共用 `internal/agent/upgrade` 的下载/校验/替换逻辑。
- **`upgrade_xray`（xray 内核替换）**：节点从 `XTLS/Xray-core` 的 release 下载压缩包，用同名 `.dgst`
  里的 `SHA2-256` 做强制校验，再解包取出 `xray`。流程与安全约束：
  1. 新二进制先在临时文件上跑 `xray version` 并比对目标版本——**在停掉 xray 之前**完成，
     避免下载到坏包先造成停服；
  2. 停 xray → 现有二进制备份为 `xray.prev` → 原子替换 → 再次探测落盘版本；
  3. 拉起失败则用 `.prev` 回滚并重试拉起；回滚后仍起不来时如实回执 `ok=false`（需人工介入）。
  4. 进度经 `upgrade_progress` 上报，`kind="xray"` 与 agent 自升级区分。
  - 旧 agent 收到 `upgrade_xray` 会静默丢弃（见 §6 未知消息语义），主控侧表现为回执超时。
  - 与 `upgrade_agent` 互斥：两者都会动可执行文件，节点侧用同一个升级锁串行化。
