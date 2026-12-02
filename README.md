# XPanel-Node

<div align="center">

**XPanel 主控面板的被控节点 Agent**  
*Go 1.27 + Xray-core v26.11.9*

[![Go Version](https://img.shields.io/badge/Go-1.27+-00ADD8?style=flat&logo=go)](https://golang.org)
[![Xray-core](https://img.shields.io/badge/Xray--core-v26.11.9-red?style=flat)](https://github.com/XTLS/Xray-core)
[![License: AGPL v3](https://img.shields.io/badge/License-AGPL_v3-blue.svg)](LICENSE)

[核心机制](#核心机制) · [安装节点](#安装节点推荐) · [自升级](#自升级) · [常用子命令](#常用子命令) · [语言与日志](#语言与日志) · [开发与发布](#开发与发布) · [内核版本说明](#内核版本说明)

</div>

---

## 项目简介

**XPanel-Node**（CLI：`xray-agent`）运行在每台代理服务器上，负责托管 `Xray-core` 进程，并通过 WSS 长连接与主控 **XPanel** 通信，完成配置下发、用户热更新、证书同步、心跳上报与流量采集。

- **主控仓库**：[XPanel](https://github.com/acdc-awa/xpanel)（`github.com/acdc-awa/xpanel`）
- **通信协议**：见 [docs/PROTOCOL.md](docs/PROTOCOL.md)（协议定义单源托管在本仓库 `pkg/protocol/`，主控经 `go.mod` 引入）
- **锁定内核**：`Xray-core v26.11.9`（Go 依赖钉 `v1.260327.1-0.20261109052709-676eaf66f8f0`）

---

## 核心机制

- **配置防炸与自动回退**：下发新配置前执行 `-self-test` 校验，启动失败自动回退至最近可用的 `.good` 配置，并与主控保持磁盘/运行双哈希对账。
- **流量至少一次投递**：内置持久化发件箱（Outbox），流量批次等待主控 ACK 后才清理，断网重连不丢计费数据。
- **内核与 Agent 解耦**：Xray 内核版本独立维护，支持主控下发 `upgrade_xray` 指令在线停机校验替换（失败自动回滚）。
- **多源镜像回退升级**：Agent 自升级支持镜像候选链自动切换与 SHA-256 强制校验。

---

## 安装节点（推荐）

在 **XPanel** 管理后台进入 **「服务器」→「新增服务器」**，复制生成的一键安装命令并在节点服务器以 `root` 执行（`--master` 指向主控域名 `/node/ws`）：

```bash
bash <(curl -fsSL https://github.com/acdc-awa/XPanel-Node/releases/latest/download/install-agent.sh) \
  --master wss://<面板域名>/node/ws \
  --node-id <ID> \
  --secret <SECRET>
```

脚本会自动完成：`xray-agent` 二进制下载与 SHA-256 校验 → 安装 `Xray-core`（含 `.dgst` 校验）→ 写入 `/etc/xray-agent/config.yml`（`0600`）→ 注册并启动 `systemd` 服务。

**高级安装参数**（完整说明见 [deploy/install-agent.sh](deploy/install-agent.sh) 头部注释）：

| 参数 | 说明 |
|---|---|
| `--agent-version <tag>` | 锁定安装指定 Agent 版本 |
| `--agent-mirror <url>` | 指定 GitHub 下载镜像/加速前缀 |
| `--agent-url <url>` | 完全自定义 Agent 二进制下载地址 |
| `--agent-file <path>` | 使用本地二进制包离线安装 |
| `--agent-digest <sha256>` | 手动指定 SHA-256 摘要校验 |
| `--xray-version <tag>` | 显式安装/切换指定 Xray-core 版本 |
| `--xray-force` | 强制按默认或指定版本重装 Xray-core |

> [!NOTE]
> Xray 内核与 Agent 版本解耦：安装脚本仅在 `xray` 缺失或不可执行时安装内核，重跑脚本升级 Agent 不会覆盖已有内核。如需换版可通过主控 **「服务器 → Xray 版本」** 或 `--xray-version` / `--xray-force` 操作。

---

## 自升级

```bash
xray-agent upgrade           # 检查 GitHub 最新 Release，SHA-256 校验后原子替换并重启
xray-agent upgrade --check   # 仅检查是否有新版本
```

下载源默认为 `acdc-awa/XPanel-Node` Releases，可在 `/etc/xray-agent/config.yml` 的 `update.repo`、`update.mirror`、`update.download_timeout` 覆盖（参考 `agent.example.yaml`）。  
升级时会按候选链顺序尝试下载：`update.mirror` 置顶，随后自动回退内置源（`github.com` → `ghproxy.net` → `gh-proxy.com` → `moeyy`），单源失败或超时（默认 `10m`）自动切换下一个。

---

## 常用子命令

```bash
xray-agent                 # 裸执行：systemd 下显示状态面板；手动部署等价前台启动
xray-agent start           # 后台启动 Agent 与托管的 Xray
xray-agent stop            # 优雅停止 Agent 并回收 Xray 子进程
xray-agent status          # 查看 Agent/Xray 进程状态、日志占用与配置摘要
xray-agent restart         # 重启 Agent（联动重启 Xray）
xray-agent logs            # 查看运行日志（支持 -n 行数、-f 实时跟踪）
xray-agent logs --size     # 查看日志占用与大小上限
xray-agent logs --vacuum   # 立即将日志裁剪至上限内
xray-agent run             # 前台运行调试（systemd 托管时需先 stop）
xray-agent lang en         # 切换 CLI 语言（zh / en / auto）
xray-agent uninstall       # 卸载服务与本地文件
```

`start` / `stop` 均为后台行为：在 systemd 环境下等价于 `systemctl start|stop xray-agent`；手动部署时 CLI 会将 `run` 托管为脱离终端的后台进程（PID 记于 `agent.pid`，自身日志写入同目录 `agent.log`），停止时先优雅退出 Agent 再收尾 Xray 子进程，避免产生孤儿进程。

---

## 语言与日志

### CLI 语言切换

CLI 默认使用中文，可通过 `xray-agent lang en` 切换为英文（切回 `zh` 或 `auto` 清除）。

> [!TIP]
> 语言状态保存在 `/run/xray-agent/lang`（systemd 下 `/run` 为 `tmpfs`，重启机器后恢复默认中文），**不写入数据库也不修改 `config.yml`**。单次临时覆盖可使用环境变量：`XRAY_AGENT_LANG=en xray-agent help`（当前覆盖 CLI 界面与提示文案，Agent 运行期日志仍为中文）。

### 日志托管机制

Xray 的 `stdout` / `stderr` 由 Agent 通过管道统一接管：一边写入 `xray.log`，一边在内存环形缓冲中保留最近 **500 行**（主控「服务器 → 诊断 → 运行日志」直接读取内存）。日志文件按大小滑动裁剪——超过 `xray.log_max_size_mb`（默认 `20MB`）时裁掉最旧的一半；外部手工 `truncate` 或替换文件后 Agent 会自动重开句柄继续写入。

> [!WARNING]
> 若绕过 Agent 手工执行 `xray run -c /etc/xray-agent/config.json`，其输出不经过 Agent 管道，日志不会进入 `xray.log`（`status` 与面板日志顶部会提示此状态），执行 `xray-agent restart` 即可重新接管。

---

## 开发与发布

```bash
go build -o agent ./cmd/agent   # 构建
go test -count=1 ./...          # 测试
go vet ./...                    # 静态检查
```

打 tag 并推送即触发 GitHub Actions 发布流水线（`.github/workflows/release.yml`）：

```bash
git tag v0.1.0 && git push origin v0.1.0
```

产出资产：`xray-agent-linux-amd64`、`xray-agent-linux-arm64`、`checksums.txt`、`install-agent.sh`。版本号经 `ldflags` 注入 `internal/agent/upgrade.Version`，随心跳上报主控展示。

---

## 内核版本说明

当前锁定 `Xray-core v26.11.9`（Go 依赖 `v1.260327.1-0.20261109052709-676eaf66f8f0`）。

<details>
<summary>点击展开：近期 Xray-core 版本差异与兼容性备忘</summary>

- **`v26.11.9` 相对 `v26.10.31`**：
  1. uTLS 默认指纹切换至 Chrome 155（`hellochrome_155`）；
  2. freedom `finalRules.blockDelay` 起弃用并改名 `delay`（旧键仍兼容但输出弃用警告）；
  3. VLESS mux 默认值调整为 `maxConcurrency=128` / `maxReuseTimes=1024`；
  4. 新增 XDRIVE 传输（面板暂未启用）。
- **`v26.10.31`（安全基线）**：紧急安全更新，默认关闭 MPTCP（修复 Linux 内核监听 IPv4 MPTCP 在 Go 1.24+ 默认开启导致的远程提权风险）。**上游已撤版 `v26.10.29`**。
- **`v26.10.29` 相对 `v26.10.21`**：
  1. freedom `blockDelay` 对 DispatchLink 型入站（VLESS / Hysteria）正式生效，避免客户端连接挂起至超时；
  2. VLESS 无 TLS / 无 vlessenc 出站仅放行 Go 口径私网（RFC1918 / 回环 / 链路本地），`100.64.0.0/10`（CGNAT / Tailscale）、`198.18.0.0/15`、`192.0.0.0/24` 等特殊段不再放行。
- **REALITY 与 mihomo 兼容性**：
  - Xray `≥ 26.9.8` 服务端强制要求 ClientHello 携带 `X25519MLKEM768` keyshare，而 mihomo 默认会剥离它。主控订阅已固定输出 `support-x25519mlkem768: true`，可用 uTLS 指纹为 `chrome` / `random`；
  - 历史上 `26.7.x` 的 `minClientVer` 默认限制已在 `26.9.8` 起被上游撤销。

</details>

---

## 许可证

本项目基于 [GNU Affero General Public License v3.0 (AGPL-3.0)](LICENSE) 开源，Copyright (C) 2026 acdc-awa：无论以二进制还是网络服务形式向他人提供，均须以相同协议开放完整源代码。

- 安装脚本运行时下载的 [Xray-core](https://github.com/XTLS/Xray-core) 官方二进制遵循 [MPL-2.0](https://github.com/XTLS/Xray-core/blob/main/LICENSE)，不受本协议约束。
- 如需商业授权（闭源或豁免 AGPL 义务），请联系作者单独洽谈。
