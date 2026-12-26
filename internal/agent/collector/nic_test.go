package collector

import (
	"testing"
	"time"
)

func TestParseIPv4AndIPv6DefaultNICs(t *testing.T) {
	route4 := `Iface	Destination	Gateway 	Flags	RefCnt	Use	Metric	Mask		MTU	Window	IRTT
warp	00000000	00000000	0001	0	0	0	00000000	0	0	0
eth0	00000000	0100000A	0003	0	0	100	00000000	0	0	0
eth1	0000A8C0	00000000	0001	0	0	100	00FFFFFF	0	0	0
eth2	00000000	0200000A	0003	0	0	200	00000000	0	0	0
`
	v4 := parseIPv4DefaultNICs(route4)
	if len(v4) != 1 || !v4["eth0"] {
		t.Fatalf("IPv4 默认路由应跳过 warp 并取最小 metric 的 eth0，实际 %v", v4)
	}

	route6 := `00000000000000000000000000000000 00 00000000000000000000000000000000 00 fe800000000000000000000000000001 00000001 00000001 00000000 00000003 he-ipv6
00000000000000000000000000000000 00 00000000000000000000000000000000 00 fe800000000000000000000000000001 00000064 00000001 00000000 00000003 ens4
fe800000000000000000000000000000 40 00000000000000000000000000000000 00 00000000000000000000000000000000 00000100 00000001 00000000 00000001 eth0
`
	v6 := parseIPv6DefaultNICs(route6)
	if len(v6) != 1 || !v6["ens4"] {
		t.Fatalf("IPv6 默认路由应跳过 he-ipv6 隧道并选中 ens4，实际 %v", v6)
	}
}

func TestSelectNICStats_DualStackUnionAndExcludeVirtual(t *testing.T) {
	dev := `Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
    lo: 99999999       0    0    0    0     0          0         0 99999999       0    0    0    0     0       0          0
  eth0: 10000000     500    0    0    0     0          0         0 20000000     600    0    0    0     0       0          0
  ens4:  3000000     100    0    0    0     0          0         0  4000000     100    0    0    0     0       0          0
  eth1:  5000000     200    0    0    0     0          0         0  6000000     200    0    0    0     0       0          0
   wg0:  2500000     100    0    0    0     0          0         0  2500000     100    0    0    0     0       0          0
tailscale0: 100000    10    0    0    0     0          0         0   100000      10    0    0    0     0       0          0
`
	all := parseAllNetDevs(dev)
	rx, tx, counters, infos := selectNICStats(all, nil, map[string]bool{"eth0": true}, map[string]bool{"ens4": true})
	if rx != 13000000 || tx != 24000000 {
		t.Fatalf("双栈默认路由并集应只计 eth0+ens4（排除内网 eth1、wg0、tailscale0），得到 rx=%d tx=%d", rx, tx)
	}
	if len(counters) != 2 || counters[0].Name != "ens4" || counters[1].Name != "eth0" {
		t.Fatalf("counters 应按名称升序只含 ens4 与 eth0，得到 %+v", counters)
	}
	if len(infos) != 5 {
		t.Fatalf("infos 应含除 lo 外全部 5 张网卡，得到 %d", len(infos))
	}

	// 手动覆盖只选 eth1（即使它不是默认路由）
	rx2, tx2, c2, _ := selectNICStats(all, []string{"eth1"}, map[string]bool{"eth0": true}, nil)
	if rx2 != 5000000 || tx2 != 6000000 || len(c2) != 1 || c2[0].Name != "eth1" {
		t.Fatalf("手动覆盖 eth1 失败: rx=%d tx=%d counters=%+v", rx2, tx2, c2)
	}
}

func TestSetNICInterfacesResetsBaselines(t *testing.T) {
	c := newTestCollector()
	c.haveNet = true
	c.haveSec = true
	c.lastRxRate = 12345
	c.peakRxRate = 99999

	if !c.SetNICInterfaces([]string{"eth0"}) {
		t.Fatal("首次设置应返回 changed=true")
	}
	if c.haveNet || c.haveSec || c.lastRxRate != 0 || c.peakRxRate != 0 {
		t.Fatal("切换网卡必须重置差分基线与峰值，防产生伪速率尖峰")
	}
	if c.SetNICInterfaces([]string{"eth0"}) {
		t.Fatal("重复设置相同网卡集合应返回 changed=false")
	}
	if !c.SetNICInterfaces(nil) {
		t.Fatal("清空覆盖切回自动应返回 changed=true")
	}
}

func TestCollectorRouteCacheAvoidsPeriodicRouteScans(t *testing.T) {
	origDev, origR4, origR6 := procNetDevFn, procIPv4RouteFn, procIPv6RouteFn
	origNetDev, origSnap := netDevInfoFn, netSnapshotFn
	origTTL, origNow := routeCacheTTL, nowFn
	t.Cleanup(func() {
		procNetDevFn, procIPv4RouteFn, procIPv6RouteFn = origDev, origR4, origR6
		netDevInfoFn, netSnapshotFn = origNetDev, origSnap
		routeCacheTTL, nowFn = origTTL, origNow
	})

	var devCalls, r4Calls, r6Calls int
	procNetDevFn = func() (string, error) {
		devCalls++
		return "Inter-| Receive | Transmit\n eth0: 1000 0 0 0 0 0 0 0 2000 0 0 0 0 0 0 0\n", nil
	}
	procIPv4RouteFn = func() (string, error) {
		r4Calls++
		return "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\neth0\t00000000\t0100000A\t0003\t0\t0\t100\t00000000\t0\t0\t0\n", nil
	}
	procIPv6RouteFn = func() (string, error) {
		r6Calls++
		return "", nil
	}
	netDevInfoFn = nil
	netSnapshotFn = nil
	routeCacheTTL = 60 * time.Second
	cur := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	nowFn = func() time.Time { return cur }

	c := newTestCollector()
	for i := 0; i < 5; i++ {
		cur = cur.Add(3 * time.Second)
		c.RealtimeSnapshot()
	}
	if devCalls != 5 {
		t.Fatalf("5 次 RealtimeSnapshot 应读 5 次 /proc/net/dev，实际 %d", devCalls)
	}
	if r4Calls != 1 || r6Calls != 1 {
		t.Fatalf("TTL 内 5 次 RealtimeSnapshot 应只读 1 次路由表，实际 v4=%d v6=%d", r4Calls, r6Calls)
	}

	// NICList 强制刷新路由表
	_ = c.NICList()
	if r4Calls != 2 || r6Calls != 2 {
		t.Fatalf("NICList 应强制刷新路由表，实际 v4=%d v6=%d", r4Calls, r6Calls)
	}

	// 超过 TTL 后再次调用 RealtimeSnapshot 应刷新一次
	cur = cur.Add(routeCacheTTL + time.Second)
	c.RealtimeSnapshot()
	if r4Calls != 3 || r6Calls != 3 {
		t.Fatalf("超过 routeCacheTTL 后应重新读取路由表，实际 v4=%d v6=%d", r4Calls, r6Calls)
	}
}

func TestSampleOnceDiscardsStaleNICOverride(t *testing.T) {
	origNetDev, origSnap := netDevInfoFn, netSnapshotFn
	t.Cleanup(func() {
		netDevInfoFn, netSnapshotFn = origNetDev, origSnap
	})

	c := newTestCollector()
	switched := false
	netDevInfoFn = nil
	netSnapshotFn = func(override []string) (uint64, uint64, []NICCounter, []NICInfo, bool) {
		if !switched {
			// 模拟 readNIC 期间 SetNICInterfaces 切换网卡（从小口 eth0 切到大口 eth1）
			switched = true
			c.SetNICInterfaces([]string{"eth1"})
			return 10_000, 20_000, nil, nil, true
		}
		return 1_000_000_000, 2_000_000_000, nil, nil, true
	}

	c.sampleOnce()
	c.mu.Lock()
	if c.haveSec {
		c.mu.Unlock()
		t.Fatal("切网卡期间返回的过期样本不得写入基线")
	}
	c.mu.Unlock()

	// 下一拍用新网卡建立基线，不得产生伪速率尖峰
	c.sampleOnce()
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.haveSec || c.lastSecRx != 1_000_000_000 {
		t.Fatalf("新网卡首拍应正常建立基线: haveSec=%v lastSecRx=%d", c.haveSec, c.lastSecRx)
	}
	if c.instRxRate != 0 || c.peakRxRate != 0 {
		t.Fatalf("切网卡首拍不得产生伪速率尖峰: inst=%v peak=%v", c.instRxRate, c.peakRxRate)
	}
}
