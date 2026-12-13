# XPanel-Node

<div align="center">

**XPanel 被控端服务（`xray-agent`）**

[![Go Version](https://img.shields.io/badge/Go-1.27+-00ADD8?style=flat&logo=go)](https://go.dev)
[![Xray-core](https://img.shields.io/badge/Xray--core-v26.11.9-red?style=flat)](https://github.com/XTLS/Xray-core)
[![License: AGPL v3](https://img.shields.io/badge/License-AGPL_v3-blue.svg)](LICENSE)

[核心机制](#核心机制) ｜ [安装部署](#安装部署) ｜ [自升级](#自升级) ｜ [CLI 命令](#cli-命令) ｜ [日志与语言](#日志与语言) ｜ [开发与发布](#开发与发布)

</div>

---

## 项目简介

**XPanel-Node**（CLI：`xray-agent`）部署在各台代理服务器上，负责托管 `Xray-core` 进程，并通过 WSS 长连接与主控 **[XPanel](https://github.com/acdc-awa/xpanel)** 通信，执行配置下发、用户热更新、证书同步、状态心跳与流量采集。

- **主控仓库**：[github.com/acdc-awa/xpanel](https://github.com/acdc-awa/xpanel)
- **通信协议**：见 [docs/PROTOCOL.md](docs/PROTOCOL.md)（协议定义单源维护于本仓库 `pkg/protocol/`，主控通过 `go.mod` 引入）
- **适配内核**：`Xray-core v26.11.9`

---

## 核心机制

- **配置校验与故障回退**：应用新配置前执行 `-self-test` 预检，Xray 启动异常时自动回退至上一可用配置（`.good`），并与主控保持磁盘/运行配置双哈希对账。
- **流量至少一次投递**：内置本地持久化发件箱（Outbox），流量上报批次须收到主控 ACK 后才予以清理，断网重连不丢失计费数据。
- **内核与 Agent 解耦**：Xray 内核版本独立于 Agent 维护，支持通过主控远程下发 `upgrade_xray` 指令在线校验更新（异常自动回滚）。
- **多源回退升级**：Agent 自升级支持镜像候选链自动故障切换，并强制校验二进制 SHA-256 摘要。

---

## 安装部署

在 **XPanel** 管理后台前往 **「服务器管理」→「新增服务器」**，复制生成的安装命令并在目标 Linux 服务器上以 `root` 权限执行：

```bash
bash <(curl -fsSL https://github.com/acdc-awa/XPanel-Node/releases/latest/download/install-agent.sh) \
  --master wss://panel.example.com/node/ws \
  --node-id <ID> \
  --secret <SECRET>
```

脚本将依次下载并校验 `xray-agent` 与 `Xray-core`、生成 `/etc/xray-agent/config.yml`（权限 `0600`），并注册启动 `systemd` 服务。

**可选安装参数**（完整说明见 [deploy/install-agent.sh](deploy/install-agent.sh)）：

| 参数 | 说明 |
|---|---|
| `--agent-version <tag>` | 安装指定版本的 Agent |
| `--agent-mirror <url>` | 指定 GitHub 下载代理前缀 |
| `--agent-url <url>` | 自定义 Agent 二进制下载地址 |
| `--agent-file <path>` | 使用本地二进制包离线安装 |
| `--agent-digest <sha256>` | 显式指定二进制 SHA-256 摘要 |
| `--xray-version <tag>` | 安装或切换至指定 Xray-core 版本 |
| `--xray-force` | 强制重新安装 Xray-core |

> [!NOTE]
> 安装脚本默认仅在本地缺少可执行 `xray` 时安装内核，重复运行脚本升级 Agent 不会覆盖已有内核。如需更换内核版本，可在主控「服务器管理」页面操作，或附加 `--xray-version` / `--xray-force` 参数。

---

## 自升级

```bash
xray-agent upgrade           # 检查最新 Release，校验 SHA-256 后原子替换并重启
xray-agent upgrade --check   # 仅检查是否存在新版本
```

升级源默认为 `acdc-awa/XPanel-Node` Releases，可在 `/etc/xray-agent/config.yml` 中通过 `update.repo`、`update.mirror`、`update.download_timeout` 覆盖（参见 `agent.example.yaml`）。配置 `update.mirror` 时优先使用自定义镜像，失败或超时（默认 `10m`）后自动按内置候选源依次回退。

---

## CLI 命令

```bash
xray-agent                 # systemd 环境下显示状态面板；手动部署环境下以前台模式启动
xray-agent start           # 后台启动 Agent 与托管的 Xray 进程
xray-agent stop            # 停止 Agent 并回收 Xray 子进程
xray-agent status          # 查看进程状态、日志体积与配置摘要
xray-agent restart         # 重启 Agent（联动重启 Xray）
xray-agent logs            # 查看运行日志（支持 -n 指定行数、-f 实时跟踪）
xray-agent logs --size     # 查看日志文件占用与容量上限
xray-agent logs --vacuum   # 立即将日志文件裁剪至容量上限内
xray-agent run             # 前台运行（供调试使用；systemd 托管时需先执行 stop）
xray-agent lang <zh|en>    # 切换 CLI 界面语言（传入 auto 恢复默认）
xray-agent uninstall       # 卸载服务并清理本地文件
```

---

## 日志与语言

- **日志托管**：Xray 的标准输出与错误流由 Agent 统一接管，一方面写入 `xray.log`（超出 `xray.log_max_size_mb` 默认 `20MB` 时自动滑动裁去旧半部），另一方面在内存环形缓冲区保留最近 500 行供主控实时调阅。请勿绕过 Agent 直接手动运行 `xray run`，否则日志无法被管道捕获（执行 `xray-agent restart` 可恢复接管）。
- **CLI 语言**：默认中文，`xray-agent lang en` 将语言偏好写入易失目录 `/run/xray-agent/lang`（不修改 `config.yml`）；单次命令也可通过环境变量 `XRAY_AGENT_LANG=en` 临时指定。

---

## 开发与发布

```bash
go build -o agent ./cmd/agent
go test -count=1 ./...
go vet ./...
```

推送版本标签即由 GitHub Actions（`.github/workflows/release.yml`）自动构建并发布 `linux/amd64`、`linux/arm64` 二进制、`checksums.txt` 及 `install-agent.sh`：

```bash
git tag v0.4.1 && git push origin v0.4.1
```

---

## 许可证

本项目基于 [AGPL-3.0](LICENSE) 协议开源，Copyright (C) 2026 acdc-awa：无论以二进制分发还是以网络服务形式对外提供，修改与衍生作品均须以相同协议开放完整源代码。安装脚本在运行时拉取的 [Xray-core](https://github.com/XTLS/Xray-core) 官方二进制遵循 [MPL-2.0](https://github.com/XTLS/Xray-core/blob/main/LICENSE) 协议。如需商业授权，请联系作者。
