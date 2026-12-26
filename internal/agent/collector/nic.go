package collector

import (
	"os"
	"sort"
	"strconv"
	"strings"
)

// NICInfo 单张网卡的探测快照（供心跳上报与面板展示）。
type NICInfo struct {
	Name      string
	RxBytes   uint64
	TxBytes   uint64
	IsDefault bool
	IsVirtual bool
	Selected  bool
}

// NICCounter 单张已选网卡的累计字节（供主控按单口独立差分）。
type NICCounter struct {
	Name    string
	RxBytes uint64
	TxBytes uint64
}

type rawNIC struct {
	name string
	rx   uint64
	tx   uint64
}

// /proc 读取接缝（便于单测注入，生产恒为真实实现）。
var (
	bootIDFn     = readLinuxBootID
	procNetDevFn = func() (string, error) {
		b, err := os.ReadFile("/proc/net/dev")
		return string(b), err
	}
	procIPv4RouteFn = func() (string, error) {
		b, err := os.ReadFile("/proc/net/route")
		return string(b), err
	}
	procIPv6RouteFn = func() (string, error) {
		b, err := os.ReadFile("/proc/net/ipv6_route")
		return string(b), err
	}
)

func readLinuxBootID() string {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// virtualNICPrefixes 隧道、容器、网桥与流量整形虚拟接口前缀。
// 注意刻意不把 bond*/VLAN 子接口（eth0.100）列入此表：裸金属/VLAN 机器的默认路由
// 往往直接落在 bond0 或 eth0.100 上，通过默认路由精准命中它们可避免与底层物理口双计；
// 仅在无路由表的兜底路径才额外跳过 bond* 与带点号的子接口。
var virtualNICPrefixes = []string{
	"docker", "br-", "veth", "virbr", "podman", "cni", "flannel", "cali", "cilium",
	"lxc", "lxd", "incus", "kube",
	"tun", "tap", "utun", "wg", "warp", "wgcf", "tailscale", "zt",
	"gre", "gretap", "erspan", "sit", "ip6tnl", "ip6gre", "ipip", "vxlan", "he-",
	"dummy", "ifb", "teql",
}

// isVirtualOrTunnelNIC 判断网卡名是否属于回环/容器/虚拟/叠加隧道接口。
func isVirtualOrTunnelNIC(name string) bool {
	low := strings.ToLower(strings.TrimSpace(name))
	if low == "" || low == "lo" {
		return true
	}
	for _, p := range virtualNICPrefixes {
		if strings.HasPrefix(low, p) {
			return true
		}
	}
	return false
}

// parseAllNetDevs 解析 /proc/net/dev，返回除 lo 外的所有接口（按名称升序稳定输出）。
func parseAllNetDevs(content string) []rawNIC {
	var out []rawNIC
	for _, line := range strings.Split(content, "\n") {
		idx := strings.Index(line, ":")
		if idx == -1 {
			continue
		}
		iface := strings.TrimSpace(line[:idx])
		if iface == "" || iface == "lo" {
			continue
		}
		fields := strings.Fields(line[idx+1:])
		if len(fields) < 9 {
			continue
		}
		rx, err1 := strconv.ParseUint(fields[0], 10, 64)
		tx, err2 := strconv.ParseUint(fields[8], 10, 64)
		if err1 == nil && err2 == nil {
			out = append(out, rawNIC{name: iface, rx: rx, tx: tx})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// parseIPv4DefaultNICs 解析 /proc/net/route，返回非虚拟/隧道接口中 metric 最小的默认路由网卡。
// 先排虚拟/隧道再选最小 metric：即使本机开了 WARP/WireGuard/Tailscale 接管默认路由，
// 也能准确命中承载真实公网包的物理网卡。
func parseIPv4DefaultNICs(content string) map[string]bool {
	res := make(map[string]bool)
	lines := strings.Split(content, "\n")
	minMetric := int64(-1)
	type cand struct {
		iface  string
		metric int64
	}
	var cands []cand
	for i, line := range lines {
		if i == 0 {
			continue // header
		}
		fields := strings.Fields(line)
		if len(fields) < 8 {
			continue
		}
		iface, dest, flagsHex, metricStr, mask := fields[0], fields[1], fields[3], fields[6], fields[7]
		if dest != "00000000" || mask != "00000000" {
			continue
		}
		flags, err := strconv.ParseUint(flagsHex, 16, 64)
		if err != nil || flags&0x1 == 0 { // RTF_UP
			continue
		}
		if isVirtualOrTunnelNIC(iface) {
			continue
		}
		metric, err := strconv.ParseInt(metricStr, 10, 64)
		if err != nil {
			metric = 0
		}
		cands = append(cands, cand{iface: iface, metric: metric})
		if minMetric == -1 || metric < minMetric {
			minMetric = metric
		}
	}
	for _, c := range cands {
		if c.metric == minMetric {
			res[c.iface] = true
		}
	}
	return res
}

// parseIPv6DefaultNICs 解析 /proc/net/ipv6_route，返回非虚拟/隧道接口中 metric 最小的 IPv6 默认路由网卡。
func parseIPv6DefaultNICs(content string) map[string]bool {
	res := make(map[string]bool)
	minMetric := uint64(0)
	haveMin := false
	type cand struct {
		iface  string
		metric uint64
	}
	var cands []cand
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}
		dest, prefixHex, metricHex, flagsHex, iface := fields[0], fields[1], fields[5], fields[8], fields[9]
		if dest != "00000000000000000000000000000000" || prefixHex != "00" {
			continue
		}
		flags, err := strconv.ParseUint(flagsHex, 16, 64)
		if err != nil || flags&0x1 == 0 { // RTF_UP
			continue
		}
		if isVirtualOrTunnelNIC(iface) {
			continue
		}
		metric, err := strconv.ParseUint(metricHex, 16, 64)
		if err != nil {
			metric = 0
		}
		cands = append(cands, cand{iface: iface, metric: metric})
		if !haveMin || metric < minMetric {
			minMetric = metric
			haveMin = true
		}
	}
	for _, c := range cands {
		if c.metric == minMetric {
			res[c.iface] = true
		}
	}
	return res
}

// selectNICStats 按「手动覆盖 > IPv4+IPv6 默认路由并集 > 非虚拟网卡兜底」规则计算选定网卡的累计字节与清单。
func selectNICStats(all []rawNIC, override []string, v4Defaults, v6Defaults map[string]bool) (rxSum, txSum uint64, counters []NICCounter, infos []NICInfo) {
	defaults := make(map[string]bool, len(v4Defaults)+len(v6Defaults))
	for k := range v4Defaults {
		defaults[k] = true
	}
	for k := range v6Defaults {
		defaults[k] = true
	}

	selectedSet := make(map[string]bool)
	if len(override) > 0 {
		for _, name := range override {
			if n := strings.TrimSpace(name); n != "" {
				selectedSet[n] = true
			}
		}
	} else {
		// 自动模式：优先取 IPv4 + IPv6 默认路由并集（过滤掉虚拟/隧道）
		for _, n := range all {
			if defaults[n.name] && !isVirtualOrTunnelNIC(n.name) {
				selectedSet[n.name] = true
			}
		}
		// 路由表不可读或无默认路由时的安全兜底：取非虚拟且非 bond/VLAN 子接口
		if len(selectedSet) == 0 {
			for _, n := range all {
				low := strings.ToLower(n.name)
				if isVirtualOrTunnelNIC(n.name) || strings.HasPrefix(low, "bond") || strings.Contains(low, ".") {
					continue
				}
				selectedSet[n.name] = true
			}
		}
	}

	infos = make([]NICInfo, 0, len(all))
	for _, n := range all {
		sel := selectedSet[n.name]
		infos = append(infos, NICInfo{
			Name:      n.name,
			RxBytes:   n.rx,
			TxBytes:   n.tx,
			IsDefault: defaults[n.name],
			IsVirtual: isVirtualOrTunnelNIC(n.name),
			Selected:  sel,
		})
		if sel {
			rxSum += n.rx
			txSum += n.tx
			counters = append(counters, NICCounter{
				Name:    n.name,
				RxBytes: n.rx,
				TxBytes: n.tx,
			})
		}
	}
	return rxSum, txSum, counters, infos
}

// readDefaultRoutes 读取本机 IPv4/IPv6 默认路由出口网卡集合（非虚拟/隧道）。
func readDefaultRoutes() (v4Defaults, v6Defaults map[string]bool) {
	if r4, err := procIPv4RouteFn(); err == nil {
		v4Defaults = parseIPv4DefaultNICs(r4)
	}
	if r6, err := procIPv6RouteFn(); err == nil {
		v6Defaults = parseIPv6DefaultNICs(r6)
	}
	return v4Defaults, v6Defaults
}

// collectNICWithDefaults 仅读取 /proc/net/dev 并结合给定默认路由集合计算选定网卡统计。
func collectNICWithDefaults(override []string, v4Defaults, v6Defaults map[string]bool) (rxSum, txSum uint64, counters []NICCounter, infos []NICInfo, ok bool) {
	devContent, err := procNetDevFn()
	if err != nil {
		return 0, 0, nil, nil, false
	}
	all := parseAllNetDevs(devContent)
	rxSum, txSum, counters, infos = selectNICStats(all, override, v4Defaults, v6Defaults)
	return rxSum, txSum, counters, infos, true
}

// collectNICSnapshot 读取本机 /proc/net/dev 与路由表，返回选定网卡累计值、逐口计数与全量网卡清单。
func collectNICSnapshot(override []string) (rxSum, txSum uint64, counters []NICCounter, infos []NICInfo, ok bool) {
	v4Defaults, v6Defaults := readDefaultRoutes()
	return collectNICWithDefaults(override, v4Defaults, v6Defaults)
}
