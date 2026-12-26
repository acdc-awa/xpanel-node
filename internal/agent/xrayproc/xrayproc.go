// Package xrayproc 托管 xray-core 子进程：启动/停止/配置校验重启/看门狗拉起。
// 结论依据《知识状态清单》A 类实测：SIGTERM 优雅退出(exit 0)、SIGKILL(137)、
// `-test` 配置错误 exit 23、启动失败 exit 255、watchdog 2s 拉起。
//
// 「启动成功」的判据（2026-09-21 实机修正）：xray 的致命错误分两段——`-test`
// （= core.LoadConfig + core.New，只做配置解析）与 server.Start()（真正绑定端口、构建路由）。
// 端口被占这类问题 -test 完全看不见（实测 `-test` 打印 Configuration OK. 而 run 秒死
// `Failed to start: ... failed to listen TCP on 443 ... bind: ...`），进程 exec 成功后
// 立刻退出。因此 Start() 必须等一个就绪窗口确认进程没退出才算"已启动"，并把退出码与
// stderr 摘要留档（Health）供心跳回传主控；看门狗按连续失败退避，达上限后停止自动拉起
// 但保留低频「慢探底」（环境类故障修好后无需人工介入即可自愈）。
//
// 另一处配套约束（2026-09-21）：主控每 2 分钟重推一次待推送配置，而"过了 -test 却起不来"
// 的配置每次应用都要先停掉正在服务的 xray 再回滚——同一份内容失败后进入冷却期，
// 冷却内的重复推送直接拒绝且不碰运行中的进程（见 RestartWithConfig）。
package xrayproc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/acdc-awa/xpanel-node/internal/agent/fsutil"
	"github.com/acdc-awa/xpanel-node/internal/agent/logfile"
)

// DefaultLogMaxBytes 日志单文件上限默认值（20MB）：超过即按大小滑动，保留尾部一半。
// 日志时效性强，留最近一段够排查；0 = 不限制（旧行为）。
const DefaultLogMaxBytes = 20 << 20

const (
	// maxStartFailures 连续启动失败达到该次数即放弃自动拉起（停止永无止境的重启），
	// 状态与原因由心跳上报主控报警；面板「重启 Xray」或新的 push_config 会重新给机会。
	// 取 8 是为了让退避真正走到 backoffMax（见 backoffFor），否则曲线在第 5 次就被截断。
	maxStartFailures = 8

	// stderrTailBytes 留档的 stderr 尾部容量（错误摘要只取关键行）。
	stderrTailBytes = 4096

	// goodSuffix 上一份成功启动过的配置副本，供开机 -test 失败时回退。
	goodSuffix = ".good"
)

// 以下为可注入的时序参数（测试用小值替换，避免用例等真实退避）：
//   - startFailureGrace 进程存活时间短于该阈值才计入「连续启动失败」（拉起失败）；
//   - watchdogInterval 看门狗巡检周期（兼作"进程已死"的发现延迟）；
//   - readyWindow spawn 后判定"起来了"的就绪窗口，覆盖 xray 百毫秒级的致命退出；
//   - backoffBase/backoffMax 连续失败的重试退避区间；
//   - probeInterval 放弃自动拉起后的慢探底周期；
//   - rejectCooldown 同一份配置内容应用失败后的重复推送冷却期。
var (
	startFailureGrace = 60 * time.Second
	watchdogInterval  = 2 * time.Second
	readyWindow       = 800 * time.Millisecond
	backoffBase       = 2 * time.Second
	backoffMax        = 60 * time.Second
	probeInterval     = 10 * time.Minute
	rejectCooldown    = 5 * time.Minute
	// crashWindow/crashWindowCount：窗口外死亡（跑了一阵才崩）的滑动窗口。这类死亡原本每次
	// 把连续失败重置为 1，于是「每隔 60s+ 死一次」（如被 OOM 杀）永远到不了上限、永不告警、
	// 永远以 2s 节奏重启；窗口内累计到阈值即视为故障，与秒死共用同一套计数与放弃通道。
	crashWindow      = 30 * time.Minute
	crashWindowCount = 3

	// 进程停止与瞬态端口占用重试时序（测试可按需缩小）。
	stopGracePeriod   = 5 * time.Second
	killWaitTimeout   = 3 * time.Second
	staleGracePeriod  = 3 * time.Second
	addrRetryCount    = 2
	addrRetryInterval = 500 * time.Millisecond
)

// run 一次子进程运行的可观测状态。退出信息由 Wait goroutine 写入、写入完毕后关闭 exited，
// 其它 goroutine 在 exited 关闭后读取（关闭操作提供 happens-before）；absorbed 仅在 p.mu 下读写。
type run struct {
	tail     *ringBuffer
	manual   atomic.Bool
	exited   chan struct{}
	code     int
	signal   string
	at       time.Time
	absorbed bool
	// logFile 本次运行的日志文件。子进程的 stdout/stderr 经 os/exec 的管道 + 拷贝 goroutine
	// 落到这里（writer 不是 *os.File 时 os/exec 必建管道），因此**必须持有到子进程退出为止**：
	// 提前关闭会让拷贝 goroutine 写失败退出，os/exec 随即关掉管道读端，子进程下一次写
	// stdout 就收到 SIGPIPE 当场死亡（见 logSink 注释）。
	logFile *logfile.Sliding
	// pid 本次拉起的 xray 进程；用于区分「agent 托管」与「别人手工启动」的 xray。
	pid int
}

// Health xray 健康快照（心跳上报主控，面板据此显示状态与失败原因）。
type Health struct {
	State     string    // running / restarting / failed / stopped
	LastError string    // 最近一次启动失败原因（含已恢复的历史原因，UI 自行决定是否淡显）
	ErrorAt   time.Time // 该原因的观测时刻
	Failures  int       // 连续启动失败次数（启动成功后归零）
	GaveUp    bool      // 是否已停止自动拉起
}

// Proc 管理单个 xray 实例。
type Proc struct {
	Bin        string
	ConfigPath string
	LogPath    string
	PidFile    string
	// LogMaxBytes 日志单文件上限（0 = 不限制）。超过即按大小滑动，只留最近的一半。
	LogMaxBytes int64

	// memTail 内存日志尾部（最近 500 行）：主控 get_logs 与本地排查直接读这里，
	// 不再每次把日志文件读进内存。由 New 初始化。
	memTail *logTail

	opMu      sync.Mutex // 串行化启停/落盘/回滚操作（锁序严格 opMu -> mu），防 RestartWithConfig / WriteConfigIfValid / Watchdog 交叉竞争 ConfigPath
	mu        sync.Mutex
	run       *run
	started   bool // 是否曾启动（用于看门狗判定"崩溃后拉起"）
	startedAt time.Time
	OnRestart func() // 崩溃后被 Watchdog 成功拉起时的回调
	// OnStarted xray 按磁盘配置成功启动后的回调（含「已在运行」的早退路径）。
	// agent 用它按该配置重建用户缓存（不变量 I5）：冷更、回滚、崩溃自愈、慢探底、手动重启
	// 都会换掉运行中 xray 的用户集，缓存必须跟着换，而不是清空（见 stats.SeedUsers）。
	OnStarted func(configPath string)
	// OnGiveUp 连续启动失败达上限、停止自动拉起时的告警回调（agent 用它立刻推一帧心跳，
	// 让主控/面板马上看到原因，而不是干等下一个心跳周期）。
	OnGiveUp func(reason string)
	// OnStateChange 进程异常退出被吸收或启动失败进入退避期时触发（agent 用它立即触发 node_event，
	// 无需等待 60s 本地巡检或连续失败达上限）。
	OnStateChange func()

	// 启动失败可观测性（2026-09-21）：连续失败计数、最近原因、退避时刻与放弃标志。
	failures     int
	gaveUp       bool
	lastErr      string
	lastErrAt    time.Time
	nextTryAt    time.Time
	giveUpNotice string      // 待投递的放弃告警：锁内置位，看门狗锁外取走并回调
	crashTimes   []time.Time // 窗口外死亡的时刻（滑动窗口，见 crashWindow）

	// 放弃前的一次性 .good 回退（2026-09-21）：回滚原本只存在于 RestartWithConfig 的
	// Start 失败分支，而"跑了一阵才崩"走不到那里。goodTried 保证每次机会只试一次。
	goodTried           bool
	goodRollbackPending bool // 待执行的 .good 回退：锁内置位，看门狗锁外执行

	// runningHash 本进程最后一次成功启动时磁盘上的配置内容哈希（心跳上报主控对账用）。
	runningHash string

	// 同内容冷却（2026-09-21）：主控每 2 分钟重推一次待推送配置，而"过了 -test 却起不来"
	// 的配置每应用一次都要先停掉正在服务的 xray 再回滚；同一份内容失败后进入冷却期，
	// 冷却内的重复推送直接拒绝且不碰运行中的进程（见 RestartWithConfig）。
	rejectedHash string
	rejectedAt   time.Time
	rejectedErr  string
}

// New 构造托管器。
func New(bin, configPath, logPath, pidFile string) *Proc {
	return &Proc{
		Bin:         bin,
		ConfigPath:  configPath,
		LogPath:     logPath,
		PidFile:     pidFile,
		LogMaxBytes: DefaultLogMaxBytes,
		memTail:     newLogTail(),
	}
}

// testTimeout 是 xray -test 的最长等待时间；超时视为配置校验失败，
// 避免因 xray 进程卡死导致 agent 消息循环永久阻塞。
const testTimeout = 10 * time.Second

// TestConfig 用 `xray -test` 校验配置（exit 0 = 通过）。
func (p *Proc) TestConfig(path string) error {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, p.Bin, "-test", "-config", path)
	out, err := cmd.CombinedOutput()
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("xray -test 超时（%v）", testTimeout)
		}
		// 退出码 23 = 配置错误（实测）；其他为启动异常
		return fmt.Errorf("xray -test 未通过: %v / %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// ownedPIDs 列出 cmdline 含本配置路径的 xray 实例 pid。
// 首选 pgrep -f 匹配完整 config_path（唯一），避免误杀；pgrep 自动排除自身。
// 精简镜像常不带 procps（pgrep 缺失），此时退回 /proc 扫描——否则归属校验恒为 false，
// Stop() 会退化成"只删 pid 文件、不杀进程"，留下跑着却没人管的孤儿 xray。
func (p *Proc) ownedPIDs() []int {
	if _, err := exec.LookPath("pgrep"); err == nil {
		out, perr := exec.Command("pgrep", "-f", p.ConfigPath).Output()
		if perr == nil {
			var pids []int
			for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
				pid, aerr := strconv.Atoi(strings.TrimSpace(line))
				if aerr == nil && pid > 0 && pid != os.Getpid() {
					pids = append(pids, pid)
				}
			}
			return pids
		}
		// pgrep 无匹配时 exit 1（正常）；其它错误交给 /proc 兜底
		if ee := new(exec.ExitError); errors.As(perr, &ee) {
			return nil
		}
	}
	return scanProcForConfig(p.ConfigPath, os.Getpid())
}

// pidOwned 校验 pid 是否属于本配置路径的 xray 实例（P1-2：防 pid 文件陈旧 + pid 复用误杀）。
func (p *Proc) pidOwned(pid int) bool {
	for _, owned := range p.ownedPIDs() {
		if owned == pid {
			return true
		}
	}
	return false
}

// isProcessGone 判断 pid 是否已彻底退出（不存在或已为僵尸态）。
func isProcessGone(pid int) bool {
	if pid <= 0 || !isProcessAlive(pid) {
		return true
	}
	if state, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat"); err == nil {
		rest := string(state)
		if i := strings.LastIndex(rest, ") "); i >= 0 && i+2 < len(rest) {
			return rest[i+2] == 'Z'
		}
	}
	return false
}

// terminatePIDs 优雅停止一组归属本配置的 pid：先 SIGTERM 等待 grace，超时后补发 SIGKILL
// 并继续等待 killWaitTimeout，确保内核关闭监听 socket 后再返回。
func (p *Proc) terminatePIDs(pids []int, grace time.Duration) {
	if len(pids) == 0 {
		return
	}
	for _, pid := range pids {
		_ = killProcess(pid, syscall.SIGTERM)
	}
	waitExit := func(timeout time.Duration) []int {
		deadline := time.Now().Add(timeout)
		for {
			var alive []int
			for _, pid := range pids {
				if !isProcessGone(pid) {
					alive = append(alive, pid)
				}
			}
			if len(alive) == 0 || !time.Now().Before(deadline) {
				return alive
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	alive := waitExit(grace)
	if len(alive) == 0 {
		return
	}
	for _, pid := range alive {
		_ = killProcess(pid, syscall.SIGKILL)
	}
	pids = alive
	_ = waitExit(killWaitTimeout)
}

// CleanupStale 停止同配置路径的残留 xray 实例（agent 异常退出遗留的孤儿进程）。
// SIGTERM 等待超时后自动升级为 SIGKILL 并等待退出，防止旧进程继续占用端口。
func (p *Proc) CleanupStale() {
	pids := p.ownedPIDs()
	if len(pids) == 0 {
		return
	}
	p.terminatePIDs(pids, staleGracePeriod)
}

// Start 启动 xray 子进程（配置已存在时使用）。
// 返回 nil 表示"确实起来了"：spawn 成功且进程活过了就绪窗口；秒死则返回带退出码与
// stderr 摘要的错误（并计入连续失败计数）。
func (p *Proc) Start() error {
	p.opMu.Lock()
	defer p.opMu.Unlock()
	return p.startSync(false)
}

// Restart 原子完成「停旧 → 可选前置回调（如关闭 gRPC 连接）→ 启动新进程（含瞬态端口占用重试）」。
// 成功启动后自动清空历史告警。
func (p *Proc) Restart(beforeStart func()) error {
	p.opMu.Lock()
	defer p.opMu.Unlock()
	if err := p.stopSync(); err != nil {
		return err
	}
	if beforeStart != nil {
		beforeStart()
	}
	return p.startWithAddrRetrySync(false, true)
}

func (p *Proc) startSync(probe bool) error {
	p.mu.Lock()
	err := p.startLocked(probe, true, false)
	p.mu.Unlock()
	if err != nil {
		return err
	}
	p.notifyStarted()
	return nil
}

// startWithAddrRetrySync 重启路径专用的启动入口：若首次拉起遇到瞬态 bind: address already in use，
// 短等待重试（不提前污染 failures/lastErr），全部耗尽后才按一次失败记账。
func (p *Proc) startWithAddrRetrySync(probe, clearErrOnSuccess bool) error {
	attempts := addrRetryCount + 1
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		lastAttempt := i == attempts-1
		p.mu.Lock()
		rBefore := p.run
		err := p.startLocked(probe, lastAttempt, clearErrOnSuccess)
		if err != nil && !lastAttempt && !isAddrInUseErr(err) {
			// 非端口占用错误：立即记入失败并中止重试
			if p.run != nil && p.run != rBefore {
				p.absorbExitLocked(p.run, probe, true)
			} else {
				p.noteFailureLocked(err.Error(), time.Now(), true, probe)
			}
			p.mu.Unlock()
			return err
		}
		p.mu.Unlock()
		if err == nil {
			p.notifyStarted()
			return nil
		}
		lastErr = err
		if !lastAttempt {
			log.Printf("xrayproc: 检测到瞬态端口占用（第 %d/%d 次），%s 后重试: %v",
				i+1, attempts, addrRetryInterval, err)
			time.Sleep(addrRetryInterval)
		}
	}
	return lastErr
}

// notifyStarted 在锁外投递「xray 已按 ConfigPath 起来」。回调会读配置文件并取别的锁
// （agent 用它重建用户缓存），持锁调用会与 Stop/Start 互等；与放弃告警同样是
// 「锁内置位、锁外投递」的写法。
func (p *Proc) notifyStarted() {
	p.mu.Lock()
	onStarted, configPath := p.OnStarted, p.ConfigPath
	p.mu.Unlock()
	if onStarted != nil {
		onStarted(configPath)
	}
}

func (p *Proc) startLocked(probe, recordFailure, clearErrOnSuccess bool) error {
	if p.IsRunning() {
		p.started = true
		if p.runningHash == "" {
			if data, rerr := os.ReadFile(p.ConfigPath); rerr == nil {
				p.runningHash = contentHash(string(data))
			}
		}
		if clearErrOnSuccess {
			p.lastErr = ""
			p.lastErrAt = time.Time{}
		}
		return nil // 已在运行
	}
	if _, err := os.Stat(p.ConfigPath); err != nil {
		reason := fmt.Sprintf("xray 配置不存在: %s", p.ConfigPath)
		if recordFailure {
			p.noteFailureLocked(reason, time.Now(), true, probe)
		}
		return errors.New(reason)
	}

	if err := os.MkdirAll(filepath.Dir(p.LogPath), 0o755); err != nil {
		return err
	}
	logFile, err := logfile.Open(p.LogPath, p.LogMaxBytes)
	if err != nil {
		return err
	}
	// 内存尾部先按磁盘历史播种（agent 重启后仍能一次看满最近 500 行，而不是从零开始）。
	if p.memTail != nil && p.memTail.Empty() {
		if text, terr := logfile.Tail(p.LogPath, memTailLines); terr == nil {
			p.memTail.Seed(text)
		}
	}

	cmd := exec.Command(p.Bin, "run", "-c", p.ConfigPath)
	r := &run{tail: newRingBuffer(stderrTailBytes), exited: make(chan struct{}), logFile: logFile}
	// stderr/stdout 同时落日志文件、本次运行的环形缓冲与跨运行的内存尾部：
	// 文件是运维现场，环形缓冲用于回传「本次启动」的致命错误，内存尾部供主控按需拉取。
	// logSink 保证写日志失败不会连带杀死子进程。
	writers := []io.Writer{logSink{logFile}, r.tail}
	if p.memTail != nil {
		writers = append(writers, p.memTail)
	}
	sink := io.MultiWriter(writers...)
	cmd.Stdout = sink
	cmd.Stderr = sink
	setSysProcAttr(cmd)
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		reason := fmt.Sprintf("xray 启动失败: %v", err)
		if recordFailure {
			p.noteFailureLocked(reason, time.Now(), true, probe)
		}
		return errors.New(reason)
	}
	r.pid = cmd.Process.Pid
	p.run = r
	p.started = true
	p.startedAt = time.Now()
	if err := os.MkdirAll(filepath.Dir(p.PidFile), 0o755); err == nil {
		_ = os.WriteFile(p.PidFile, []byte(strconv.Itoa(cmd.Process.Pid)), 0o644)
	}
	// 异步 Wait 回收子进程，避免僵尸（僵尸会导致 kill(pid,0) 误判存活），
	// 同时把退出码、信号名与 stderr 尾部留档——旧实现直接丢弃，导致"为什么没起来"无从回答。
	// 日志文件在 Wait 返回后关闭：此时 os/exec 的拷贝 goroutine 已结束，关闭不再影响任何人。
	go func() {
		werr := cmd.Wait()
		r.code = exitCodeOf(werr)
		r.signal = exitSignalOf(werr)
		r.at = time.Now()
		_ = logFile.Close()
		close(r.exited)
	}()

	// 就绪窗口：进程在窗口内退出 = 启动失败（xray 的 bind 失败/配置错误都在百毫秒级退出）。
	select {
	case <-r.exited:
		return fmt.Errorf("xray 启动后立即退出（%s）", p.absorbExitLocked(r, probe, recordFailure))
	case <-time.After(readyWindow):
	}
	// 进程活过就绪窗口：启动成功，清除退避重试时刻与连续失败计数，解除放弃态与回退标志
	p.nextTryAt = time.Time{}
	p.failures, p.gaveUp, p.goodTried, p.goodRollbackPending = 0, false, false, false
	if clearErrOnSuccess {
		p.lastErr = ""
		p.lastErrAt = time.Time{}
	}
	// 注意：p.crashTimes 为 10 分钟滑动窗口，绝不在就绪窗口结束时清空；
	// 它按时间自淘汰，或在 ResetFailures 时显式清零。
	// 记下「本进程启动时磁盘上的内容」：心跳把它与磁盘哈希一起上报，主控据此判断
	// 节点跑的是不是它以为的那份配置（磁盘被第三方改过时两个哈希会分叉）。
	if data, rerr := os.ReadFile(p.ConfigPath); rerr == nil {
		p.runningHash = contentHash(string(data))
	}
	return nil
}

// Stop 停止 xray（SIGTERM 优雅退出，超时后 SIGKILL）。
func (p *Proc) Stop() error {
	p.opMu.Lock()
	defer p.opMu.Unlock()
	return p.stopSync()
}

func (p *Proc) stopSync() error {
	p.mu.Lock()
	p.started = false
	r := p.run
	// 标记本次退出是主动停止：Wait goroutine 据此分类，不计入启动失败。
	if r != nil {
		r.manual.Store(true)
	}
	// 没有"本进程启动过"的实例了，运行中哈希随之作废（心跳据此区分"停止"与"跑着别的配置"）。
	p.runningHash = ""
	pid := p.pidFromFile()
	p.mu.Unlock()

	// 1. 若有本进程托管且尚未退出的子进程：优先等待 Wait goroutine 关闭 r.exited，
	//    确保 OS 彻底回收进程与监听 socket 后再返回；SIGTERM 超时则补发 SIGKILL 并继续等待。
	managedStopped := false
	if r != nil && r.pid > 0 {
		select {
		case <-r.exited:
			managedStopped = true
		default:
			_ = killProcess(r.pid, syscall.SIGTERM)
			select {
			case <-r.exited:
			case <-time.After(stopGracePeriod):
				_ = killProcess(r.pid, syscall.SIGKILL)
				select {
				case <-r.exited:
				case <-time.After(killWaitTimeout):
				}
			}
			managedStopped = true
		}
	}

	// 2. 若 pid 文件指向非当前托管的实例（如上一轮 agent 遗留的孤儿），做归属校验后停止。
	if pid > 0 && (!managedStopped || r == nil || pid != r.pid) {
		if p.pidOwned(pid) {
			p.terminatePIDs([]int{pid}, stopGracePeriod)
		}
	}

	// 3. 兜底清理同配置路径的任何残留 xray 实例（防 pid 文件陈旧/丢失导致旧进程占端口）。
	if rem := p.ownedPIDs(); len(rem) > 0 {
		p.terminatePIDs(rem, stopGracePeriod)
	}

	_ = os.Remove(p.PidFile)
	return nil
}

// RestartWithConfig 写配置 → 校验 → 重启。新配置"spawn 成功但秒死"也算启动失败并回滚
// 到上一份配置（旧实现只看 spawn，坏配置会永久顶掉好配置、节点静默宕机）。
//
// 同一份内容在冷却期内被重复推送时直接拒绝、不碰运行中的进程：主控每 2 分钟补推一次待推送
// 配置，而每次应用都要先停掉正在服务的 xray 再回滚（回滚成功也要重启一次），会退化成
// "每 2 分钟断一次用户"。冷却过后自动放行重试，环境类故障修好即可自愈。
func (p *Proc) RestartWithConfig(configJSON string) error {
	hash := contentHash(configJSON)
	if err := p.rejectRepeat(hash); err != nil {
		return err
	}
	p.opMu.Lock()
	defer p.opMu.Unlock()
	// 幂等短路：进程正在运行，且运行中与磁盘均已是同一份配置内容时，跳过无意义的停服重启。
	if hash != "" && p.IsRunning() {
		diskHash, runningHash := p.Hashes()
		if diskHash == hash && runningHash == hash {
			p.clearRejected()
			return nil
		}
	}
	if err := os.MkdirAll(filepath.Dir(p.ConfigPath), 0o755); err != nil {
		return err
	}
	// U5（2026-08-14）：先 -test 后落盘——临时文件校验通过才原子替换，
	// 避免坏配置覆盖磁盘上的好配置（xray 崩溃后 watchdog 用坏配置反复拉起失败，节点永久宕机）。
	tmp := p.tmpConfigPath("apply")
	if err := os.WriteFile(tmp, []byte(configJSON), 0o644); err != nil {
		return fmt.Errorf("写入临时配置失败: %w", err)
	}
	if err := p.TestConfig(tmp); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	// 保留上一份好配置作回滚（覆盖前备份）
	if _, err := os.Stat(p.ConfigPath); err == nil {
		_ = os.Rename(p.ConfigPath, p.ConfigPath+".bak")
	}
	if err := os.Rename(tmp, p.ConfigPath); err != nil {
		return fmt.Errorf("替换配置失败: %w", err)
	}
	// 新配置给一次干净的失败预算（否则上次的放弃态会立刻压制它）
	p.ResetFailures()
	if err := p.stopSync(); err != nil {
		return err
	}
	if err := p.startWithAddrRetrySync(false, true); err != nil {
		// 记下"这份内容起不来"：冷却期内主控重推同一份内容会被直接拒绝（不再反复停服）
		p.noteRejected(hash, err)
		// 启动失败：回滚到上一份好配置并再试一次（保留新配置失败的 lastErr）
		if _, serr := os.Stat(p.ConfigPath + ".bak"); serr == nil {
			_ = os.Rename(p.ConfigPath+".bak", p.ConfigPath)
			_ = p.stopSync()
			if rerr := p.startWithAddrRetrySync(false, false); rerr == nil {
				return fmt.Errorf("新配置无法启动（%v），已回滚到上一份配置", err)
			}
			return err
		}
		return err
	}
	// 新配置已生效：清理备份，并留一份"上一份可用配置"副本供开机回退
	_ = os.Remove(p.ConfigPath + ".bak")
	_ = fsutil.CopyFile(p.ConfigPath, p.ConfigPath+goodSuffix, 0o644)
	p.clearRejected()
	return nil
}

// tmpConfigPath 配置的临时写入路径。必须以 .json 结尾：xray 配置格式纯按扩展名判定
// （core/config.go GetFormatByExtension 仅认 json/jsonc/yaml/yml/toml/pb，无内容嗅探），
// 旧命名 .tmp 会让 -test 直接报 "Failed to get format"（实机 pending 悬挂的真正根因）。
func (p *Proc) tmpConfigPath(tag string) string {
	return strings.TrimSuffix(p.ConfigPath, ".json") + "." + tag + ".json"
}

// WriteConfigIfValid 只把配置写进磁盘（临时文件 -test 通过后原子替换），**不重启 xray**。
//
// 用途：热更（gRPC AlterInbound）之后让磁盘与运行中的用户集保持一致（不变量 I2：磁盘 =
// 运行中配置的快照）。磁盘是"下次启动的输入"，热更本身不影响运行中的进程，所以这里
// 绝不能 Stop/Start——它只是把同一份用户集写下去，好让节点重启（自愈 / 开机 / 手动重启）
// 不会把用户集回退到上一次冷更。
//
// 与 RestartWithConfig 的刻意差异：
//  1. 不碰同内容冷却：内容冷却针对的是"整份配置应用失败"，用去拒绝热更会让封禁 / 到期
//     用户摘不掉（把一个小问题放大成 P1 同类的问题）。这里 -test 不过就直接报错回主控。
//  2. 验证通过且原子落盘成功后，同步刷新 .good 副本，防止崩溃回退覆盖为过期的旧冷推配置复活已删/到期用户。
func (p *Proc) WriteConfigIfValid(configJSON string) error {
	if configJSON == "" {
		return nil
	}
	p.opMu.Lock()
	defer p.opMu.Unlock()
	if err := os.MkdirAll(filepath.Dir(p.ConfigPath), 0o755); err != nil {
		return err
	}
	tmp := p.tmpConfigPath("hot")
	if err := os.WriteFile(tmp, []byte(configJSON), 0o644); err != nil {
		return fmt.Errorf("写入临时配置失败: %w", err)
	}
	if err := p.TestConfig(tmp); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, p.ConfigPath); err != nil {
		return fmt.Errorf("替换配置失败: %w", err)
	}
	// 热更配置落盘且通过 -test：同步刷新 .good 副本
	_ = fsutil.CopyFile(p.ConfigPath, p.ConfigPath+goodSuffix, 0o644)
	return nil
}

// rejectRepeat 同内容冷却拒绝：这份配置内容刚应用失败过且仍在冷却期内，直接返回错误，
// 不写配置、不重启（当前运行的配置继续服务）。
// 只有真正尝试并失败才刷新冷却时刻（noteRejected），拒绝本身不刷新——否则主控的周期重推
// 会把冷却无限推后，环境修好后也永远等不到重试。
func (p *Proc) rejectRepeat(hash string) error {
	if hash == "" {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if hash != p.rejectedHash {
		return nil
	}
	left := time.Until(p.rejectedAt.Add(rejectCooldown))
	if left <= 0 {
		return nil
	}
	return fmt.Errorf("同一份配置在 %s 前应用失败（%s），%s 内不再重复应用（当前配置继续运行，冷却过后自动重试）",
		time.Since(p.rejectedAt).Truncate(time.Second), p.rejectedErr, left.Truncate(time.Second))
}

// noteRejected 记下「这份内容应用失败」并开始冷却（见 rejectRepeat）。
func (p *Proc) noteRejected(hash string, cause error) {
	if hash == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rejectedHash, p.rejectedAt = hash, time.Now()
	p.rejectedErr = truncateRunes(cause.Error(), maxErrText)
}

// clearRejected 清除同内容冷却（这份内容已成功应用）。
func (p *Proc) clearRejected() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.clearRejectedLocked()
}

// clearRejectedLocked 清除同内容冷却（调用方须持有 p.mu）。
func (p *Proc) clearRejectedLocked() {
	p.rejectedHash, p.rejectedErr = "", ""
	p.rejectedAt = time.Time{}
}

// IsRunning 通过 pid 文件 + isProcessAlive 判断进程存活；僵尸（Z）视为不在运行。
func (p *Proc) IsRunning() bool {
	pid := p.pidFromFile()
	if pid <= 0 {
		return false
	}
	if !isProcessAlive(pid) {
		return false
	}
	// 僵尸进程 kill(0) 仍成功，需检查 /proc/<pid>/stat 的 state
	if state, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat"); err == nil {
		// 形如 "12345 (xray) S ..."，state 是最后一个 ') ' 后的第一个字符
		rest := string(state)
		if i := strings.LastIndex(rest, ") "); i >= 0 && i+2 < len(rest) {
			return rest[i+2] != 'Z'
		}
	}
	return true
}

func (p *Proc) pidFromFile() int {
	data, err := os.ReadFile(p.PidFile)
	if err != nil {
		return 0
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pid <= 0 {
		return 0
	}
	return pid
}

// Watchdog 崩溃自动拉起（每 watchdogInterval 检测一次）。
// 连续启动失败按 backoffFor 退避，达 maxStartFailures 后停止自动拉起（不再永无止境地
// 拉起 xray），此后按 probeInterval 慢探底；状态与原因留给心跳上报主控。
// 只有真正拉起来的那次（含探底成功）才触发 OnRestart。
func (p *Proc) Watchdog(stop <-chan struct{}) {
	ticker := time.NewTicker(watchdogInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			p.check()
		}
	}
}

// check 一个看门狗周期：吸收退出信息 → 判定是否需要拉起（退避中不动手；已放弃则走慢探底）。
// 若 RestartWithConfig / WriteConfigIfValid 正持有 opMu，直接跳过本拍，避免在半途回滚或换盘期间抢占 ConfigPath。
func (p *Proc) check() {
	p.dispatchGiveUpNotice() // 先投递上一拍遗留的告警
	if !p.opMu.TryLock() {
		return
	}
	defer p.opMu.Unlock()

	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return
	}
	exitChanged := false
	if r := p.run; r != nil {
		select {
		case <-r.exited:
			if summary := p.absorbExitLocked(r, false, true); summary != "" && !r.manual.Load() {
				exitChanged = true
			}
		default:
		}
	}
	running := p.IsRunning()
	gaveUp := p.gaveUp
	wait := time.Until(p.nextTryAt)
	p.mu.Unlock()

	if exitChanged {
		p.fireStateChange()
	}

	if running {
		p.mu.Lock()
		if !p.startedAt.IsZero() && time.Since(p.startedAt) >= startFailureGrace {
			// 先淘汰超出滑动窗口的历史崩溃记录，避免过期记录永久阻塞警告清除
			if len(p.crashTimes) > 0 {
				cut := time.Now().Add(-crashWindow)
				kept := p.crashTimes[:0]
				for _, t := range p.crashTimes {
					if t.After(cut) {
						kept = append(kept, t)
					}
				}
				p.crashTimes = kept
			}
			// 若当前未处于滑动窗口高频崩溃状态，清零启动失败计数、.good 回退标志与历史告警
			if len(p.crashTimes) < crashWindowCount {
				if p.failures > 0 {
					p.failures = 0
					p.gaveUp = false
					p.goodTried = false
					p.goodRollbackPending = false
				}
				if p.lastErr != "" {
					p.lastErr = ""
					p.lastErrAt = time.Time{}
				}
			}
		}
		p.mu.Unlock()
		return
	}
	// 达上限且还没试过回退：把磁盘配置换回「上一份真正启动成功过的配置」（.good）再拉一次。
	// 这一步必须在 Start 之前（否则会先按坏配置白拉一轮），且只做一次。
	if p.takeGoodRollback() {
		if p.tryGoodRollback() {
			p.fireRestart()
			return
		}
		p.dispatchGiveUpNotice() // 回退也失败：立即告警，不等下一拍
		return
	}
	if wait > 0 {
		return
	}
	if gaveUp {
		// 慢探底：放弃自动拉起后仍按 probeInterval 试一次。失败不计数、不重复告警，
		// 环境类故障（开机期端口被占等）修好后无需人工介入即可自愈。
		if err := p.startSync(true); err != nil {
			log.Printf("xrayproc: xray 慢探底失败（保持停止自动拉起，%s 后再试）: %v", probeInterval, err)
			return
		}
	} else if err := p.startSync(false); err != nil {
		p.mu.Lock()
		failures, gaveUpNow := p.failures, p.gaveUp
		p.mu.Unlock()
		// 放弃那条日志由 noteStartFailureLocked 在状态跃迁时打，这里只报单次失败
		if !gaveUpNow {
			log.Printf("xrayproc: xray 拉起失败（连续 %d/%d 次）: %v", failures, maxStartFailures, err)
			p.fireStateChange()
		}
		p.dispatchGiveUpNotice() // 本拍刚达上限：立即告警，不等下一拍
		return
	}
	// 真的拉起来了（普通拉起或慢探底成功）：触发崩溃自愈回调。
	// 探底成功时 startLocked 已清空 failures/gaveUp/nextTryAt，状态自然回到 running。
	p.fireRestart()
}

// fireStateChange 投递「xray 状态变化（异常退出/进入退避）」回调（锁外执行）。
func (p *Proc) fireStateChange() {
	p.mu.Lock()
	fn := p.OnStateChange
	p.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// fireRestart 投递「xray 被拉起来了」回调（锁外执行，回调会触发重连等外部动作）。
func (p *Proc) fireRestart() {
	p.mu.Lock()
	onRestart := p.OnRestart
	p.mu.Unlock()
	if onRestart != nil {
		go onRestart()
	}
}

// takeGoodRollback 取走「该做一次 .good 回退」的标志（锁内置位、锁外执行）。
func (p *Proc) takeGoodRollback() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	pending := p.goodRollbackPending
	p.goodRollbackPending = false
	return pending
}

// tryGoodRollback 放弃自动拉起之前的一次性尝试：把磁盘配置换回「上一份真正启动成功过的
// 配置」（.good，RestartWithConfig 成功时留的副本）再拉一次。
//
// 为什么需要：回滚逻辑原本只存在于 RestartWithConfig 的 Start 失败分支，而「跑了一阵才崩」
// （就绪窗口之外）与开机拉起根本走不到那里——那类故障里最可能的正是"这份配置本身有问题"，
// 而它不会自己恢复，只能靠这一次回退。只试一次（goodTried）：失败即转入放弃 + 报警，
// 不构成新的死循环；环境类故障（端口被占）回退也救不了，仍由慢探底等环境恢复。
func (p *Proc) tryGoodRollback() bool {
	good := p.ConfigPath + goodSuffix
	data, err := os.ReadFile(good)
	if err != nil {
		// 没有可回退的副本：这条路走不通，直接放弃（再从 1 数到 8 只是多挨 8 次）
		p.markGaveUp(p.failureReason())
		return false
	}
	if err := os.WriteFile(p.ConfigPath, data, 0o644); err != nil {
		log.Printf("xrayproc: 回退上一份可用配置失败: %v", err)
		p.markGaveUp(p.failureReason())
		return false
	}
	// 回退后给一次干净的失败预算：这份内容此前真的启动成功过，值得从零重试
	p.ResetFailures()
	p.markGoodTried()
	log.Printf("xrayproc: 连续启动失败达上限，已回退到上一份可用配置（%s）并重试", good)
	if err := p.startSync(false); err != nil {
		reason := fmt.Sprintf("回退到上一份可用配置后仍启动失败: %v", err)
		log.Printf("xrayproc: %s", reason)
		p.markGaveUp(reason)
		return false
	}
	return true
}

// markGoodTried 标记「本次机会已用过 .good 回退」（成功启动或新的机会会清零）。
func (p *Proc) markGoodTried() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.goodTried = true
}

// failureReason 最近一次失败原因（空则给一句兜底文案——告警不能是空串）。
func (p *Proc) failureReason() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lastErr == "" {
		return "连续启动失败"
	}
	return p.lastErr
}

// markGaveUp 直接进入放弃态（用于"回退也失败"这种手段已用尽的情形）：从 1 数到 8 只会让
// 节点多挨 8 次无效拉起，这里直接置到上限并投递告警。
func (p *Proc) markGaveUp(reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failures = maxStartFailures
	p.lastErr, p.lastErrAt = reason, time.Now()
	p.giveUpLocked(reason)
}

// dispatchGiveUpNotice 取走并投递放弃告警（回调在锁外执行，避免持锁跑外部代码）。
// 回调尚未就位时不取走通知，留给下一拍——先取后判会让告警被静默丢弃。
func (p *Proc) dispatchGiveUpNotice() {
	p.mu.Lock()
	onGiveUp := p.OnGiveUp
	var notice string
	if onGiveUp != nil {
		notice = p.takeGiveUpNoticeLocked()
	}
	p.mu.Unlock()
	if notice != "" {
		onGiveUp(notice)
	}
}

// absorbExitLocked 把某次运行的退出信息并入失败账（仅当进程已退出），返回本次退出的原因摘要。
// 调用方须持有 p.mu；同一 run 只吸收一次（重复调用返回空串）。
// recordFailure=false 仅用于重启瞬态端口占用的中间尝试，避免将瞬态冲突提前写入 failures/lastErr。
func (p *Proc) absorbExitLocked(r *run, probe, recordFailure bool) string {
	if r.absorbed {
		return ""
	}
	summary := formatExit(r.code, r.signal, r.tail.String())
	if !recordFailure {
		return summary
	}
	r.absorbed = true
	if r.manual.Load() {
		return summary // 我们主动停的，不是故障
	}
	quick := r.at.Sub(p.startedAt) < startFailureGrace
	p.noteFailureLocked(summary, r.at, quick, probe)
	return summary
}

// noteFailureLocked 记一次启动失败：普通拉起走连续计数（达上限即放弃并告警），
// 慢探底只更新原因与下次探底时刻。
func (p *Proc) noteFailureLocked(reason string, at time.Time, quick, probe bool) {
	if probe {
		p.noteProbeFailureLocked(reason, at)
		return
	}
	p.noteStartFailureLocked(reason, at, quick)
}

// noteStartFailureLocked 记一次启动失败：连续计数、原因留档、达上限即放弃自动拉起
// （此后转入慢探底，见 check）。
// quick=false 表示进程跑了一阵才崩：单次算新故障（重新计 1 次），但同一滑动窗口内
// 累计到 crashWindowCount 次就不再当偶发——否则"每隔 60s+ 死一次"永远到不了上限。
func (p *Proc) noteStartFailureLocked(reason string, at time.Time, quick bool) {
	if quick {
		p.failures++
	} else {
		p.crashTimes = append(p.crashTimes, at)
		cut := at.Add(-crashWindow)
		kept := p.crashTimes[:0]
		for _, t := range p.crashTimes {
			if t.After(cut) {
				kept = append(kept, t)
			}
		}
		p.crashTimes = kept
		if len(p.crashTimes) >= crashWindowCount {
			p.failures = len(p.crashTimes) - crashWindowCount + 2
		} else {
			p.failures = 1
		}
	}
	p.lastErr = reason
	p.lastErrAt = at
	if p.failures >= maxStartFailures {
		if !p.goodTried && !p.gaveUp {
			// 放弃之前先给"回退到上一份可用配置"一次机会（见 tryGoodRollback）：
			// 锁内置位，由 check() 在锁外执行（回退要写文件 + Start，不能在锁内做）。
			p.goodTried, p.goodRollbackPending = true, true
			p.nextTryAt = time.Time{} // 下一拍立即执行
			log.Printf("xrayproc: xray 连续 %d 次启动失败，先回退到上一份可用配置再试一次（最近原因: %s）",
				p.failures, reason)
			return
		}
		p.giveUpLocked(reason)
		return
	}
	p.nextTryAt = time.Now().Add(backoffFor(p.failures))
}

// giveUpLocked 进入放弃态：停自动拉起、留一条待投递的告警、转入慢探底（调用方须持有 p.mu）。
func (p *Proc) giveUpLocked(reason string) {
	if !p.gaveUp {
		p.gaveUp = true
		p.giveUpNotice = reason
		log.Printf("xrayproc: xray 连续 %d 次启动失败，已停止自动拉起（最近原因: %s）；"+
			"此后每 %s 慢探底一次，也可在面板「重启 Xray」或重新下发配置立即重试",
			p.failures, reason, probeInterval)
	}
	p.nextTryAt = time.Now().Add(probeInterval)
}

// noteProbeFailureLocked 记一次慢探底失败：只更新原因与下次探底时刻，不增连续失败计数、
// 不重复投递放弃告警——面板上的"连续失败 N 次"停在放弃那一刻的数值。
func (p *Proc) noteProbeFailureLocked(reason string, at time.Time) {
	p.lastErr = reason
	p.lastErrAt = at
	p.nextTryAt = time.Now().Add(probeInterval)
}

// takeGiveUpNoticeLocked 取走待投递的放弃告警（调用方须持有 p.mu）。
func (p *Proc) takeGiveUpNoticeLocked() string {
	n := p.giveUpNotice
	p.giveUpNotice = ""
	return n
}

// ResetFailures 清零连续失败、放弃态、窗口外死亡窗口与同内容冷却（面板「重启 Xray」/
// 新配置下发时调用，重新给机会——包括立刻重试此前被冷却拒绝的那份配置，这正是管理员
// 修好环境后的动作）。.good 回退机会一并复位：每次新机会都允许试一次回退。
func (p *Proc) ResetFailures() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failures, p.gaveUp, p.nextTryAt = 0, false, time.Time{}
	p.crashTimes, p.goodTried, p.goodRollbackPending = nil, false, false
	p.clearRejectedLocked()
}

// Health 返回 xray 健康快照（心跳上报主控）。
func (p *Proc) Health() Health {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := Health{LastError: p.lastErr, ErrorAt: p.lastErrAt, Failures: p.failures, GaveUp: p.gaveUp}
	switch {
	case p.IsRunning():
		// 先看进程实况：pid 文件指向活着的 xray（含上一轮 agent 遗留、本轮未托管的实例）
		// 也应如实报 running，不能因为本进程没 spawn 过就说"未启动"。
		h.State = "running"
	case !p.started:
		h.State = "stopped"
	case p.gaveUp:
		h.State = "failed"
	default:
		h.State = "restarting"
	}
	return h
}

// EnsureUsableConfig 开机配置体检：配置缺失时写自举最小模板；-test 不通过时回退到
// 上一份可用配置副本（.good）。返回一句"发生了什么"的说明（空 = 无需说明）；
// 除"已写入自举最小配置"这条正常路径外，说明同时记入 Health.LastError，
// 让面板能看到"这次开机为什么不是当前配置在跑"。
func (p *Proc) EnsureUsableConfig() string {
	if _, err := os.Stat(p.ConfigPath); err != nil {
		written, werr := EnsureBootstrapConfig(p.ConfigPath)
		if werr != nil {
			note := fmt.Sprintf("写入自举最小配置失败（xray 暂不启动）: %v", werr)
			p.setNotice(note)
			return note
		}
		if written {
			return "已写入自举最小配置（主控尚未下发配置）"
		}
	}
	if err := p.TestConfig(p.ConfigPath); err == nil {
		return ""
	} else if _, serr := os.Stat(p.ConfigPath + goodSuffix); serr != nil {
		// 无回退可用：如实上报，交给看门狗退避重试（可能是环境问题，重启未必能修好）
		note := fmt.Sprintf("开机配置校验失败且无可回退副本: %v", err)
		p.setNotice(note)
		return note
	}
	data, rerr := os.ReadFile(p.ConfigPath + goodSuffix)
	if rerr != nil {
		note := fmt.Sprintf("读取上一份可用配置失败: %v", rerr)
		p.setNotice(note)
		return note
	}
	if werr := os.WriteFile(p.ConfigPath, data, 0o644); werr != nil {
		note := fmt.Sprintf("回退上一份可用配置失败: %v", werr)
		p.setNotice(note)
		return note
	}
	if terr := p.TestConfig(p.ConfigPath); terr != nil {
		note := fmt.Sprintf("回退的上一份可用配置也校验不过: %v", terr)
		p.setNotice(note)
		return note
	}
	note := "开机配置校验失败，已回退到上一份可用配置"
	p.setNotice(note)
	return note
}

// setNotice 把一条"配置层"的说明写进 Health.LastError（不计入连续失败计数）。
func (p *Proc) setNotice(note string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lastErr = note
	p.lastErrAt = time.Now()
}

// Status 返回运行状态。与 Health() 同口径：pid 文件指向活着的 xray 即算运行
// （含上一轮 agent 遗留、本轮未托管的实例），否则同一帧心跳里 xray_running 与
// xray_state 会互相打架。未托管时 startedAt 为零值，运行时长报 0。
func (p *Proc) Status() (running bool, pid int, startedAt time.Time, uptimeSec int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.IsRunning() {
		return false, 0, time.Time{}, 0
	}
	var uptime int64
	if !p.startedAt.IsZero() {
		uptime = int64(time.Since(p.startedAt).Seconds())
	}
	return true, p.pidFromFile(), p.startedAt, uptime
}

// Hashes 返回磁盘配置与「本进程最后一次成功启动时」的配置内容哈希（心跳上报，主控据此
// 对账：running 与主控记的已生效内容不一致 = 节点跑的不是它以为的那份配置）。
// running 为空表示当前没有本进程启动过的实例（未托管 / 已停止）。
func (p *Proc) Hashes() (disk, running string) {
	if data, err := os.ReadFile(p.ConfigPath); err == nil {
		disk = contentHash(string(data))
	}
	p.mu.Lock()
	running = p.runningHash
	p.mu.Unlock()
	return disk, running
}

// Logs 返回最近 n 行日志（上限 memTailLines）。
// 优先读内存尾部——主控每次拉日志不再把文件读进内存；agent 刚重启、内存还空时回退读盘。
func (p *Proc) Logs(n int) (string, error) {
	if n <= 0 {
		n = 100
	}
	if n > memTailLines {
		n = memTailLines
	}
	text, ok := "", false
	if p.memTail != nil {
		text, ok = p.memTail.Tail(n)
	}
	if !ok {
		var err error
		text, err = logfile.Tail(p.LogPath, n)
		if err != nil {
			return "", err
		}
	}
	return p.annotateLogs(text), nil
}

// UnmanagedPIDs 列出使用本配置路径、但不是本 agent 拉起的 xray 进程。
// 这类进程的 stdout/stderr 不经过 agent 管道，日志不会出现在 xray.log 里——
// 面板/CLI 必须显式提示，否则运维会以为「节点没日志」。
func (p *Proc) UnmanagedPIDs() []int {
	p.mu.Lock()
	own := 0
	if p.run != nil {
		select {
		case <-p.run.exited:
			// 本次进程已退出：pid 不再代表由我们托管的实例（可能已被系统复用）。
		default:
			own = p.run.pid
		}
	}
	p.mu.Unlock()
	var out []int
	for _, pid := range p.ownedPIDs() {
		if pid != own {
			out = append(out, pid)
		}
	}
	return out
}

// annotateLogs 在日志前加一行说明（非托管 xray 进程 / 日志为空的原因）。
func (p *Proc) annotateLogs(text string) string {
	pids := p.UnmanagedPIDs()
	if len(pids) == 0 {
		return text
	}
	parts := make([]string, 0, len(pids))
	for _, pid := range pids {
		parts = append(parts, strconv.Itoa(pid))
	}
	note := fmt.Sprintf("# 提示: 检测到非 agent 托管的 xray 进程 (PID %s)，其输出不经过 agent，"+
		"以下日志可能不完整；执行 xray-agent restart 可让 agent 重新接管", strings.Join(parts, ", "))
	if strings.TrimSpace(text) == "" {
		return note
	}
	return note + "\n" + text
}
