package protocol

import (
	"strings"
	"testing"
)

func TestNewPayloadsEncodeDecode(t *testing.T) {
	// push_cert 编解码（含 PEM 多行内容）
	raw2, err := Encode(MsgPushCert, "req-2", PushCertPayload{
		Domain: "test.local", CertPEM: "-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----\n", KeyPEM: "-----BEGIN PRIVATE KEY-----\nBBB\n-----END PRIVATE KEY-----\n",
	})
	if err != nil {
		t.Fatal(err)
	}
	m2, _ := Decode(raw2)
	if m2.Type != MsgPushCert || m2.ID != "req-2" {
		t.Errorf("帧字段不符: %+v", m2)
	}
	var p2 PushCertPayload
	if err := m2.PayloadTo(&p2); err != nil {
		t.Fatal(err)
	}
	if p2.Domain != "test.local" || !strings.Contains(p2.CertPEM, "BEGIN CERTIFICATE") || !strings.Contains(p2.KeyPEM, "BEGIN PRIVATE KEY") {
		t.Errorf("push_cert 载荷不符: %+v", p2)
	}

	// result 回执 data 透传
	raw4, _ := Encode(MsgResult, "req-1", ResultPayload{OK: true, Data: map[string]any{"tag": "relay-a", "uuid": "u"}})
	m4, _ := Decode(raw4)
	var r ResultPayload
	if err := m4.PayloadTo(&r); err != nil {
		t.Fatal(err)
	}
	if !r.OK {
		t.Error("OK 应为 true")
	}
	data, ok := r.Data.(map[string]any)
	if !ok || data["tag"] != "relay-a" || data["uuid"] != "u" {
		t.Errorf("回执 data 不符: %v", r.Data)
	}
}

func TestTelemetryV2Payloads(t *testing.T) {
	// 1. OnlinePayload 空用户序列化必含 "online_users":0，且省略空切片
	rawOnline, err := Encode(MsgOnline, "", OnlinePayload{OnlineUsers: 0, TS: 1700000000})
	if err != nil {
		t.Fatal(err)
	}
	s := string(rawOnline)
	if !strings.Contains(s, `"online_users":0`) {
		t.Fatalf("OnlinePayload 0 在线时必须显式序列化 online_users:0，实际: %s", s)
	}
	if strings.Contains(s, `"online_ips"`) || strings.Contains(s, `"user_rates"`) {
		t.Fatalf("OnlinePayload 空切片应被省略，实际: %s", s)
	}

	// 2. AuthPayload 向后兼容：旧 agent 仅发 node_id/secret 时 XrayRunning 为 nil；
	//    新 agent 显式发 xray_running=false 时反序列化为非 nil 且值为 false。
	oldRaw := []byte(`{"type":"auth","payload":{"node_id":"n1","secret":"s1"}}`)
	mOld, err := Decode(oldRaw)
	if err != nil {
		t.Fatal(err)
	}
	var aOld AuthPayload
	if err := mOld.PayloadTo(&aOld); err != nil {
		t.Fatal(err)
	}
	if aOld.NodeID != "n1" || aOld.Secret != "s1" || aOld.XrayRunning != nil || len(aOld.Caps) != 0 {
		t.Fatalf("旧 auth 解码不符: %+v", aOld)
	}

	running := false
	newRaw, err := Encode(MsgAuth, "", AuthPayload{
		NodeID:      "n2",
		Secret:      "s2",
		Version:     "v0.5.0",
		XrayVersion: "26.12.22",
		Caps:        []string{CapPushCA, CapSyncCerts},
		BootID:      "boot-123",
		XrayRunning: &running,
		XrayState:   "failed",
		DiskHash:    "disk-abc",
		RunningHash: "run-def",
	})
	if err != nil {
		t.Fatal(err)
	}
	mNew, err := Decode(newRaw)
	if err != nil {
		t.Fatal(err)
	}
	var aNew AuthPayload
	if err := mNew.PayloadTo(&aNew); err != nil {
		t.Fatal(err)
	}
	if aNew.XrayRunning == nil || *aNew.XrayRunning != false || aNew.BootID != "boot-123" || aNew.DiskHash != "disk-abc" {
		t.Fatalf("新 auth 解码不符: %+v", aNew)
	}

	// 3. MetricsPayload telemetry_v2 形态：带 mem/disk，省略 user_rates / boot_id / xray_running
	rawMetrics, err := Encode(MsgMetrics, "", MetricsPayload{
		CPU:       12.5,
		Mem:       1024,
		MemTotal:  4096,
		Disk:      2048,
		DiskTotal: 8192,
		RxRate:    100,
		TxRate:    200,
		TS:        1700000001,
	})
	if err != nil {
		t.Fatal(err)
	}
	ms := string(rawMetrics)
	for _, want := range []string{`"mem":1024`, `"mem_total":4096`, `"disk":2048`, `"disk_total":8192`} {
		if !strings.Contains(ms, want) {
			t.Fatalf("MetricsPayload 缺少 %s: %s", want, ms)
		}
	}
	for _, forbid := range []string{`"user_rates"`, `"boot_id"`, `"xray_running"`} {
		if strings.Contains(ms, forbid) {
			t.Fatalf("telemetry_v2 MetricsPayload 不应携带 %s: %s", forbid, ms)
		}
	}

	// 4. NodeEventPayload 编解码
	rawEv, err := Encode(MsgNodeEvent, "", NodeEventPayload{
		XrayRunning:  true,
		XrayState:    "running",
		DiskHash:     "dh",
		RunningHash:  "rh",
		XrayVersion:  "26.12.22",
		XrayFailures: 0,
		TS:           1700000002,
	})
	if err != nil {
		t.Fatal(err)
	}
	mEv, err := Decode(rawEv)
	if err != nil || mEv.Type != MsgNodeEvent {
		t.Fatalf("NodeEvent 解码失败: %v, %+v", err, mEv)
	}
	var ev NodeEventPayload
	if err := mEv.PayloadTo(&ev); err != nil {
		t.Fatal(err)
	}
	if !ev.XrayRunning || ev.XrayState != "running" || ev.DiskHash != "dh" || ev.XrayVersion != "26.12.22" {
		t.Fatalf("NodeEventPayload 字段不符: %+v", ev)
	}
}
