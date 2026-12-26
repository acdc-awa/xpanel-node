// Package protocol 定义主控-节点通信协议（主控与 Agent 共用）。
//
// 传输：WebSocket（生产 wss 由用户自备反代终止 TLS 后以明文 ws 转发给主控，主控恒监听 ws）。
// 消息：JSON 文本帧，{type, id, payload}，请求-响应用 id 配对。
package protocol

import (
	"encoding/json"
	"errors"
)

// 消息类型常量（与《系统设计方案》§4.3 对齐）。
const (
	// 节点 → 主控
	MsgAuth          = "auth"
	MsgHeartbeat     = "heartbeat"
	MsgTrafficReport = "traffic_report"
	MsgResult        = "result"
	// MsgMetrics 快车道实时指标（2026-11-01）：整机实时资源与网卡累计计数，默认 3s 一帧。
	// 主控声明 CapMetricsSplit 或 CapTelemetryV2 时启用；CapTelemetryV2 下同时承载 mem/disk，
	// 并移除 user_rates/boot_id/xray_running。
	MsgMetrics = "metrics"
	// MsgOnline 活跃用户遥测（telemetry_v2）：在线人数（0 也必发）、在线 IP 快照与每用户瞬时速率，
	// 默认 5s 一帧。仅在主控 auth_ok.caps 声明 CapTelemetryV2 时发送。
	MsgOnline = "online"
	// MsgNodeEvent 节点状态事件（telemetry_v2）：Xray 运行状态/失败原因/配置哈希/内核版本变化时
	// 立即推送 + 本地 60s 巡检有变化才推，稳态零流量。仅在主控声明 CapTelemetryV2 时发送。
	MsgNodeEvent = "node_event"

	// 主控 → 节点
	MsgPushConfig  = "push_config"
	MsgSyncUsers   = "sync_users"
	MsgRestartXray = "restart_xray"
	MsgGetStatus   = "get_status"
	MsgGetLogs     = "get_logs"
	// MsgTrafficAck 主控→节点：流量批次落库回执（审计 F1）。节点收到 ok=true 才删本地批次；
	// 未收到（写库失败/主控崩溃/回执丢失）则保留重发，由主控侧 BatchID 去重兜住重复投递。
	MsgTrafficAck = "traffic_ack"

	// 证书下发（内部账户 setup/rotate 已随 relay 模型一并退役，见 PROTOCOL.md）
	MsgPushCert  = "push_cert"  // 主控→节点：TLS 证书下发落盘
	MsgPushCA    = "push_ca"    // 主控→节点：CA 根证书下发落盘（出站 TLS 验签用，不含私钥）
	MsgSyncCerts = "sync_certs" // 主控→节点：证书目录 GC（只保留当前引用的托管证书）

	// 运维指令
	MsgUpgradeAgent    = "upgrade_agent"    // 主控→节点：升级 agent 二进制（自升级，见 internal/agent/upgrade）
	MsgUpgradeXray     = "upgrade_xray"     // 主控→节点：替换 node 上的 xray 内核二进制（停 xray → 校验 → 替换 → 拉起）
	MsgUpgradeProgress = "upgrade_progress" // 节点→主控：agent 升级进度状态上报
	MsgAgentSettings   = "agent_settings"   // 主控→节点：下发上报/心跳等运行时设置（0=保持不变）

	// 认证握手结果（主控→节点，首条 auth 消息的应答帧类型）
	MsgAuthOK  = "auth_ok"
	MsgAuthBad = "bad_auth"
)

// Message 为统一消息帧。
type Message struct {
	Type    string          `json:"type"`
	ID      string          `json:"id,omitempty"` // 请求 ID，result 回执时回填
	Payload json.RawMessage `json:"payload,omitempty"`
}

// Encode 编码消息帧。
func Encode(typ, id string, payload any) ([]byte, error) {
	var raw json.RawMessage
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		raw = b
	}
	return json.Marshal(Message{Type: typ, ID: id, Payload: raw})
}

// Decode 解码消息帧。
func Decode(data []byte) (*Message, error) {
	var m Message
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m.Type == "" {
		return nil, errors.New("消息缺少 type 字段")
	}
	return &m, nil
}

// Payload 解析消息负载到 v。
func (m *Message) PayloadTo(v any) error {
	if len(m.Payload) == 0 {
		return nil
	}
	return json.Unmarshal(m.Payload, v)
}
