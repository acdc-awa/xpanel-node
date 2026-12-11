//go:build linux

package xrayproc

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func writePidFile(t *testing.T, p *Proc, pid int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p.PidFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.PidFile, []byte(strconv.Itoa(pid)), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestStopKillsOwnedXray 伪造"我们的 xray"（argv 含配置路径），Stop 应能终止它并清理 pid 文件。
func TestStopKillsOwnedXray(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "xray.json")
	pidFile := filepath.Join(t.TempDir(), "xray.pid")
	p := New("/bin/sh", cfgPath, filepath.Join(t.TempDir(), "x.log"), pidFile)

	// sh 的 cmdline 里带上配置路径（# 注释末尾），使 pgrep -f 命中；TERM 时连带杀掉子进程
	script := "sleep 300 & C=$!; trap 'kill $C 2>/dev/null; exit 0' TERM; wait # " + cfgPath
	cmd := exec.Command("sh", "-c", script)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// 必须回收子进程——与 Proc.Start 里那行同理，不回收则 sh 退出后成为僵尸，而
	// isProcessAlive 用 kill(pid,0) 判定，僵尸一直返回成功 ⇒ Stop 的宽限期循环与
	// 存活检查都会把已退出的进程看成还活着，本用例必然超时失败（实测 5s+5s=10s）。
	// 用 Wait 的返回作退出信号而不是轮询裸 PID：进程被回收后 PID 可能被系统复用给
	// 别的进程，轮询会偶发误判存活。
	exited := make(chan struct{})
	go func() { _, _ = cmd.Process.Wait(); close(exited) }()
	writePidFile(t, p, cmd.Process.Pid)

	if err := p.Stop(); err != nil {
		t.Fatalf("Stop 报错: %v", err)
	}
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop 未终止被归属的进程")
	}
	if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
		t.Fatalf("pid 文件应被清理: %v", err)
	}
}

// TestStopRefusesUnrelatedPID pid 文件指向无关进程（cmdline 无配置路径）：
// Stop 不得误杀，仅清理陈旧 pid 文件（P1-2 核心断言）。
func TestStopRefusesUnrelatedPID(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "xray.json")
	pidFile := filepath.Join(t.TempDir(), "xray.pid")
	p := New("/bin/sh", cfgPath, filepath.Join(t.TempDir(), "x.log"), pidFile)

	cmd := exec.Command("sleep", "300")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill() }()
	writePidFile(t, p, cmd.Process.Pid)

	if err := p.Stop(); err != nil {
		t.Fatalf("Stop 报错: %v", err)
	}
	if !isProcessAlive(cmd.Process.Pid) {
		t.Fatal("归属校验失败：无关进程被误杀")
	}
	if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
		t.Fatalf("陈旧 pid 文件应被清理: %v", err)
	}
}

// TestCleanupStaleEscalatesToSIGKILL 验证忽略 SIGTERM 的残留孤儿进程在超时后会被 SIGKILL 彻底清理。
func TestCleanupStaleEscalatesToSIGKILL(t *testing.T) {
	origStale, origKill := staleGracePeriod, killWaitTimeout
	staleGracePeriod, killWaitTimeout = 200*time.Millisecond, 2*time.Second
	t.Cleanup(func() { staleGracePeriod, killWaitTimeout = origStale, origKill })

	cfgPath := filepath.Join(t.TempDir(), "xray.json")
	p := New("/bin/sh", cfgPath, filepath.Join(t.TempDir(), "x.log"), filepath.Join(t.TempDir(), "x.pid"))

	cmd := exec.Command("sh", "-c", "trap '' TERM; sleep 300 # "+cfgPath)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() { _, _ = cmd.Process.Wait(); close(exited) }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	p.CleanupStale()
	select {
	case <-exited:
	case <-time.After(3 * time.Second):
		t.Fatal("CleanupStale 未对忽略 SIGTERM 的残留进程升级 SIGKILL")
	}
}

// TestStopEscalatesToSIGKILLAndWaitsExit 验证忽略 SIGTERM 的归属进程在 Stop 超时后升级 SIGKILL 并等待退出完成。
func TestStopEscalatesToSIGKILLAndWaitsExit(t *testing.T) {
	origGrace, origKill := stopGracePeriod, killWaitTimeout
	stopGracePeriod, killWaitTimeout = 200*time.Millisecond, 2*time.Second
	t.Cleanup(func() { stopGracePeriod, killWaitTimeout = origGrace, origKill })

	cfgPath := filepath.Join(t.TempDir(), "xray.json")
	pidFile := filepath.Join(t.TempDir(), "xray.pid")
	p := New("/bin/sh", cfgPath, filepath.Join(t.TempDir(), "x.log"), pidFile)

	cmd := exec.Command("sh", "-c", "trap '' TERM; sleep 300 # "+cfgPath)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() { _, _ = cmd.Process.Wait(); close(exited) }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	writePidFile(t, p, cmd.Process.Pid)

	if err := p.Stop(); err != nil {
		t.Fatalf("Stop 报错: %v", err)
	}
	select {
	case <-exited:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop 未在 SIGKILL 后等待进程退出")
	}
}
