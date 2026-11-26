// Package velox 为 Mihomo 内核提供原生级超高速传输加速引擎：
// 1. 跨节点首包并发赛马（Multi-Node First-Flight TLS Racing）：针对 URLTest / Fallback / LoadBalance 策略组，
//    按目标域名实时 UCB1 强化学习评分挑出 Top-3 存活节点并发投递幂等 TLS ClientHello，谁最先从远端抓回
//    ServerHello 谁瞬间接管，彻底消除跨海 SYN 丢包、路由绕路与晚高峰长尾毛刺；
// 2. 手动单节点防卡顿对冲（Single-Node Hedge）：对用户手动固定在 Selector 的单节点绝不乱切国家 IP 防风控，
//    而是在 55ms 延迟后发起同节点第二路对冲，既保地区纯净又消灭 2~5 秒抽风；
// 3. 按域名 UCB1 强化学习选路雷达：为每个具体网站独立记忆最优节点组合。
package velox

import (
	"context"
	"errors"
	"math"
	"net"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// groupProxiesProvider 匹配 Mihomo 内置 URLTest / Fallback / LoadBalance / Selector 的公开方法，
// 通过接口抽象避免反向导入 adapter/outboundgroup 造成包循环依赖。
type groupProxiesProvider interface {
	Proxies() []C.Proxy
}

// VeloxStats 汇总内核级并发赛马引擎的实时运行遥测（供 /stats 与 /velox 仪表盘展示）。
type VeloxStats struct {
	Enabled         bool                       `json:"enabled"`
	TotalRaces      uint64                     `json:"total_races"`
	CrossNodeRaces  uint64                     `json:"cross_node_races"`
	SingleNodeHedge uint64                     `json:"single_node_hedge"`
	BackupWins      uint64                     `json:"backup_wins"`
	AvgWinLatencyMs float64                    `json:"avg_win_latency_ms"`
	TopDomains      []DomainRouteSnapshot      `json:"top_domains"`
	H2Gateway       H2GatewayStats             `json:"h2_gateway"`
}

// DomainRouteSnapshot 展示内核 UCB1 雷达为特定域名学到的最优节点排行。
type DomainRouteSnapshot struct {
	Host      string  `json:"host"`
	BestNode  string  `json:"best_node"`
	AvgMs     float64 `json:"avg_ms"`
	Samples   int     `json:"samples"`
	RunnerUp  string  `json:"runner_up,omitempty"`
}

type nodeMetric struct {
	emaMs     float64
	samples   int
	failures  int
	lastSeen  time.Time
}

type engine struct {
	disabled bool

	mu     sync.RWMutex
	domain map[string]map[string]*nodeMetric // host -> nodeName -> metric

	totalRaces      atomic.Uint64
	crossNodeRaces  atomic.Uint64
	singleNodeHedge atomic.Uint64
	backupWins      atomic.Uint64
	winLatencyUsSum atomic.Uint64
	winLatencyCount atomic.Uint64
}

var defaultEngine = &engine{
	disabled: os.Getenv("VELOX_DISABLE") == "1",
	domain:   make(map[string]map[string]*nodeMetric),
}

// Stats 导出当前内核 Velox 引擎的实时完整遥测。
func Stats() VeloxStats {
	var avgMs float64
	if cnt := defaultEngine.winLatencyCount.Load(); cnt > 0 {
		avgMs = float64(defaultEngine.winLatencyUsSum.Load()) / float64(cnt) / 1000.0
	}

	defaultEngine.mu.RLock()
	var top []DomainRouteSnapshot
	for host, nmap := range defaultEngine.domain {
		type item struct {
			name    string
			ms      float64
			samples int
		}
		var list []item
		for name, st := range nmap {
			if st.samples > 0 && st.emaMs > 0 {
				list = append(list, item{name: name, ms: st.emaMs, samples: st.samples})
			}
		}
		if len(list) == 0 {
			continue
		}
		sort.Slice(list, func(i, j int) bool { return list[i].ms < list[j].ms })
		snap := DomainRouteSnapshot{
			Host:     host,
			BestNode: list[0].name,
			AvgMs:    math.Round(list[0].ms*10) / 10,
			Samples:  list[0].samples,
		}
		if len(list) > 1 {
			snap.RunnerUp = list[1].name
		}
		top = append(top, snap)
	}
	defaultEngine.mu.RUnlock()

	sort.Slice(top, func(i, j int) bool { return top[i].Samples > top[j].Samples })
	if len(top) > 16 {
		top = top[:16]
	}

	return VeloxStats{
		Enabled:         !defaultEngine.disabled,
		TotalRaces:      defaultEngine.totalRaces.Load(),
		CrossNodeRaces:  defaultEngine.crossNodeRaces.Load(),
		SingleNodeHedge: defaultEngine.singleNodeHedge.Load(),
		BackupWins:      defaultEngine.backupWins.Load(),
		AvgWinLatencyMs: math.Round(avgMs*10) / 10,
		TopDomains:      top,
		H2Gateway:       embeddedGatewayStats(),
	}
}

// PeekableConn 抽象 Mihomo tunnel 中传入的带缓冲入站连接，避免与内部结构体紧耦合。
type PeekableConn interface {
	net.Conn
	Buffered() int
	Peek(n int) ([]byte, error)
	Discard(n int) (int, error)
	Peeked() bool
}

// RaceTCPConn 在 Mihomo 转发核心中对出站 TLS 流量执行跨节点 Top-3 并发首包赛马或单节点防卡顿对冲。
// 返回值 handled=false 表示本次连接不适合赛马（如 DIRECT/REJECT/非 TLS/超大不完整握手帧），调用方直接走原生逻辑。
func RaceTCPConn(
	ctx context.Context,
	proxy C.Proxy,
	metadata *C.Metadata,
	inbound PeekableConn,
	peekMutex *sync.Mutex,
) (remoteConn C.Conn, consumed int, handled bool, err error) {
	if defaultEngine.disabled || proxy == nil || metadata == nil {
		return nil, 0, false, nil
	}
	// 跳过无需代理或本地直连的规则
	if isBypassType(proxy.Type()) {
		return nil, 0, false, nil
	}

	// 1. 解析代理树：区分“允许自动优选的多节点组”与“用户手动固定的单节点”
	candidates, outerChains, isCrossNode := defaultEngine.selectCandidates(proxy, metadata)
	if len(candidates) == 0 {
		return nil, 0, false, nil
	}

	// 2. 等待完整 TLS ClientHello 进入缓冲（兼容现代浏览器带后量子密钥扩展的大尺寸握手帧，避免发送半截包卡死）
	peekMutex.Lock()
	bufLen := inbound.Buffered()
	if bufLen == 0 {
		_ = inbound.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		_, _ = inbound.Peek(1)
		_ = inbound.SetReadDeadline(time.Time{})
		bufLen = inbound.Buffered()
	}
	if bufLen < 6 {
		peekMutex.Unlock()
		return nil, 0, false, nil
	}
	peeked, peekErr := inbound.Peek(bufLen)
	if peekErr != nil || !isTLSClientHello(peeked) {
		peekMutex.Unlock()
		return nil, 0, false, nil
	}

	// 校验 TLS Record 声明的总长度（5 字节记录头 + 大端 16 位负载长度），若未收齐则短等补齐完整一帧
	recordLen := int(peeked[3])<<8 | int(peeked[4])
	fullLen := 5 + recordLen
	if fullLen > 4096 {
		// 超出 bufio.Reader 默认缓冲上限时安全退回 Mihomo 原生流程，绝不截断握手帧
		peekMutex.Unlock()
		return nil, 0, false, nil
	}
	if len(peeked) < fullLen {
		_ = inbound.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
		fullPeek, fullErr := inbound.Peek(fullLen)
		_ = inbound.SetReadDeadline(time.Time{})
		if fullErr != nil || len(fullPeek) < fullLen {
			peekMutex.Unlock()
			return nil, 0, false, nil
		}
		peeked = fullPeek
	}

	// 拷贝一份独立切片供并发赛道只读投递，避免底层缓冲复用竞争
	clientHello := make([]byte, len(peeked))
	copy(clientHello, peeked)
	peekMutex.Unlock()

	hostKey := metadata.Host
	if hostKey == "" && metadata.DstIP.IsValid() {
		hostKey = metadata.DstIP.String()
	}

	defaultEngine.totalRaces.Add(1)
	if isCrossNode {
		defaultEngine.crossNodeRaces.Add(1)
	} else {
		defaultEngine.singleNodeHedge.Add(1)
	}

	// 3. 执行首包并发赛马：跨节点模式 0ms 双节点齐发 + 40ms 第 3 节点补发；单节点模式 0ms 主路 + 55ms 对冲路
	winnerConn, firstReply, winLane, winNode, winLat, raceErr := defaultEngine.executeRace(
		ctx, hostKey, metadata, candidates, clientHello, isCrossNode,
	)
	if raceErr != nil || winnerConn == nil {
		// 赛马整体失败时安全退回 Mihomo 原生 retry 流程，不消费任何客户端字节
		return nil, 0, false, nil
	}

	// 4. 胜出节点已完整消耗 clientHello 并抢回远端 ServerHello：从入站缓冲丢弃已发字节并封装 CachedConn
	peekMutex.Lock()
	_, _ = inbound.Discard(len(clientHello))
	peekMutex.Unlock()

	// 补全外层策略组链，确保 Clash Verge 界面连接监控中准确展示胜出节点链路！
	for i := len(outerChains) - 1; i >= 0; i-- {
		winnerConn.AppendToChains(outerChains[i])
	}

	if winLane > 0 {
		defaultEngine.backupWins.Add(1)
		log.Debugln("[VELOX] %s 备用赛道 #%d (%s) 反超胜出! 首包耗时=%.1fms",
			hostKey, winLane+1, winNode, float64(winLat.Microseconds())/1000.0)
	}
	defaultEngine.winLatencyUsSum.Add(uint64(winLat.Microseconds()))
	defaultEngine.winLatencyCount.Add(1)

	wrapped := newVeloxConn(winnerConn, firstReply)
	return wrapped, len(clientHello), true, nil
}

// selectCandidates 沿代理组链向下拆包：
// - 若碰到 URLTest / Fallback / LoadBalance 组，按该域名历史 UCB1 评分挑出最多 3 个存活不同节点跨节点赛马；
// - 若最终落到 Selector 选中的单节点，保持该节点不变（绝不跨区防风控），构造 2 路同节点对冲列表。
func (e *engine) selectCandidates(root C.Proxy, metadata *C.Metadata) (candidates []C.Proxy, outerChains []C.ProxyAdapter, isCrossNode bool) {
	hostKey := metadata.Host
	if hostKey == "" && metadata.DstIP.IsValid() {
		hostKey = metadata.DstIP.String()
	}

	cur := root
	for depth := 0; depth < 8 && cur != nil; depth++ {
		t := cur.Type()
		if isBypassType(t) {
			return nil, nil, false
		}

		// 若当前层是允许自动择优的多节点组（URLTest / Fallback / LoadBalance），展开其下存活节点做 UCB1 Top-3 挑选！
		if t == C.URLTest || t == C.Fallback || t == C.LoadBalance {
			if gp, ok := cur.Adapter().(groupProxiesProvider); ok {
				rawList := gp.Proxies()
				topNodes := e.rankTopNodes(hostKey, rawList, metadata, 3)
				if len(topNodes) >= 2 {
					outerChains = append(outerChains, cur)
					return topNodes, outerChains, true
				}
			}
		}

		// 继续向下拆解嵌套组（例如 PROXY(Selector) -> 自动选择(URLTest) -> 真实节点）
		next := cur.Unwrap(metadata, true)
		if next == nil || next == cur {
			// 已抵达最终叶子节点：构造同节点双路防丢包对冲
			return []C.Proxy{cur, cur}, outerChains, false
		}
		outerChains = append(outerChains, cur)
		cur = next
	}
	return nil, nil, false
}

// rankTopNodes 结合 Mihomo 自身测速先验与内核按域名 UCB1 实时统计，筛选出最快的 maxN 个不同可用节点。
func (e *engine) rankTopNodes(host string, list []C.Proxy, metadata *C.Metadata, maxN int) []C.Proxy {
	type scoredProxy struct {
		p     C.Proxy
		score float64
	}

	e.mu.RLock()
	hMap := e.domain[host]
	totalSamples := 1
	for _, st := range hMap {
		totalSamples += st.samples
	}

	seen := make(map[string]bool)
	var scored []scoredProxy
	for _, p := range list {
		if p == nil || isBypassType(p.Type()) {
			continue
		}
		// 若组里套着子策略组，先解到最终出站代理
		leaf := p
		for d := 0; d < 4; d++ {
			unwrapped := leaf.Unwrap(metadata, false)
			if unwrapped == nil || unwrapped == leaf {
				break
			}
			leaf = unwrapped
		}
		if leaf == nil || isBypassType(leaf.Type()) || seen[leaf.Name()] {
			continue
		}
		seen[leaf.Name()] = true

		alive := leaf.AliveForTestUrl("")
		baseDelay := float64(leaf.LastDelayForTestUrl(""))
		if !alive && baseDelay == 0 {
			// 跳过明显离线节点（若全部未测速则仍允许参与首次探索）
			baseDelay = 900.0
		} else if baseDelay == 0 {
			baseDelay = 220.0
		}

		score := baseDelay
		if hMap != nil {
			if st, ok := hMap[leaf.Name()]; ok && st.samples > 0 {
				failPenalty := float64(st.failures) * 320.0
				exploreBonus := 55.0 * math.Sqrt(math.Log(float64(totalSamples+1))/float64(st.samples))
				score = st.emaMs + failPenalty - exploreBonus
			}
		}
		scored = append(scored, scoredProxy{p: leaf, score: score})
	}
	e.mu.RUnlock()

	if len(scored) == 0 {
		return nil
	}
	sort.Slice(scored, func(i, j int) bool { return scored[i].score < scored[j].score })

	n := len(scored)
	if n > maxN {
		n = maxN
	}
	out := make([]C.Proxy, n)
	for i := 0; i < n; i++ {
		out[i] = scored[i].p
	}
	return out
}

type laneOutcome struct {
	laneIdx    int
	nodeName   string
	conn       C.Conn
	firstReply []byte
	latency    time.Duration
	won        *atomic.Bool
	err        error
}

// executeRace 并发拉起候选节点赛道并写入同一份只读 TLS ClientHello，
// 以“谁最先拿到远端 ServerHello 首响应字节”作为胜负判据，彻底破解 Lazy Dial 假快现象！
func (e *engine) executeRace(
	ctx context.Context,
	hostKey string,
	metadata *C.Metadata,
	candidates []C.Proxy,
	clientHello []byte,
	isCrossNode bool,
) (C.Conn, []byte, int, string, time.Duration, error) {
	raceCtx, cancelRace := context.WithTimeout(ctx, 6*time.Second)
	defer cancelRace()

	resCh := make(chan laneOutcome, len(candidates))
	var wg sync.WaitGroup

	launchLane := func(idx int) {
		cand := candidates[idx]
		metaCopy := metadata.Clone()
		wg.Add(1)
		go func() {
			defer wg.Done()
			t0 := time.Now()
			c, err := cand.DialContext(raceCtx, metaCopy)
			if err != nil {
				if raceCtx.Err() == nil {
					e.recordNodeMetric(hostKey, cand.Name(), 0, false)
				}
				resCh <- laneOutcome{laneIdx: idx, nodeName: cand.Name(), err: err}
				return
			}

			// 绑定瞬时取消钩子：一旦其他赛道胜出触发 cancelRace()，未胜出的慢赛道连接在 0ms 内立刻被关闭释放，杜绝 5s 协程残留
			wonFlag := &atomic.Bool{}
			stopCancelWatch := context.AfterFunc(raceCtx, func() {
				if !wonFlag.Load() {
					_ = c.Close()
				}
			})

			// 立即把完整首帧 TLS ClientHello 写入节点通道（此时 Shadowsocks/VMess/VLESS/Trojan 才会真正连向海外节点！）
			_ = c.SetWriteDeadline(time.Now().Add(4 * time.Second))
			if _, err := c.Write(clientHello); err != nil {
				stopCancelWatch()
				_ = c.Close()
				if raceCtx.Err() == nil {
					e.recordNodeMetric(hostKey, cand.Name(), 0, false)
				}
				resCh <- laneOutcome{laneIdx: idx, nodeName: cand.Name(), err: err}
				return
			}
			_ = c.SetWriteDeadline(time.Time{})

			// 阻塞等待远端返回第一批 TLS ServerHello 字节
			replyBuf := make([]byte, 8192)
			_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
			n, err := c.Read(replyBuf)
			_ = c.SetReadDeadline(time.Time{})

			if err != nil || n == 0 {
				stopCancelWatch()
				_ = c.Close()
				if err == nil {
					err = errors.New("velox: empty server hello")
				}
				// 仅在非“被其他胜出赛道主动取消”的情况下才记作节点真故障，避免污染 UCB1 与同节点对冲延迟统计
				if raceCtx.Err() == nil {
					e.recordNodeMetric(hostKey, cand.Name(), 0, false)
				}
				resCh <- laneOutcome{laneIdx: idx, nodeName: cand.Name(), err: err}
				return
			}

			lat := time.Since(t0)
			e.recordNodeMetric(hostKey, cand.Name(), lat, true)
			resCh <- laneOutcome{
				laneIdx:    idx,
				nodeName:   cand.Name(),
				conn:       c,
				firstReply: replyBuf[:n],
				latency:    lat,
				won:        wonFlag,
			}
		}()
	}

	// 发车节奏：
	// - 跨节点赛马：Top-1 和 Top-2 在 0ms 同毫秒齐发竞速，若 40ms 未决出胜负则 Top-3 补发；
	// - 同节点对冲：主路 0ms 发射，仅当 55ms 内未回首包时才发射第 2 路防丢包对冲，兼顾低负载与零卡顿！
	launched := 0
	launchLane(0)
	launched++
	if isCrossNode && len(candidates) >= 2 {
		launchLane(1)
		launched++
	}

	var staggerTimer *time.Timer
	var staggerCh <-chan time.Time
	scheduleNext := func() {
		if launched >= len(candidates) {
			staggerCh = nil
			return
		}
		delay := 55 * time.Millisecond
		if isCrossNode {
			delay = 40 * time.Millisecond
		}
		staggerTimer = time.NewTimer(delay)
		staggerCh = staggerTimer.C
	}
	scheduleNext()
	defer func() {
		if staggerTimer != nil {
			staggerTimer.Stop()
		}
	}()

	var (
		winner   *laneOutcome
		lastErr  error
		failures int
	)

	for winner == nil {
		select {
		case <-raceCtx.Done():
			lastErr = raceCtx.Err()
			goto Done
		case <-staggerCh:
			launchLane(launched)
			launched++
			scheduleNext()
		case r := <-resCh:
			if r.err == nil && r.conn != nil {
				// 必须在 cancelRace() 前先标记获胜，防止 AfterFunc 误关胜出连接
				if r.won != nil {
					r.won.Store(true)
				}
				winner = &r
				goto Done
			}
			lastErr = r.err
			failures++
			if failures >= launched && launched < len(candidates) {
				if staggerTimer != nil {
					staggerTimer.Stop()
				}
				launchLane(launched)
				launched++
				scheduleNext()
			} else if failures >= len(candidates) {
				goto Done
			}
		}
	}

Done:
	cancelRace()
	// 异步回收所有输掉比赛的慢连接，零阻塞交付胜出通道
	go func() {
		wg.Wait()
		close(resCh)
		for rem := range resCh {
			if rem.conn != nil {
				_ = rem.conn.Close()
			}
		}
	}()

	if winner == nil {
		if lastErr == nil {
			lastErr = errors.New("velox: all race lanes failed")
		}
		return nil, nil, 0, "", 0, lastErr
	}
	return winner.conn, winner.firstReply, winner.laneIdx, winner.nodeName, winner.latency, nil
}

func (e *engine) recordNodeMetric(host, nodeName string, lat time.Duration, ok bool) {
	if host == "" || nodeName == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	hMap, exists := e.domain[host]
	if !exists {
		// 控制内存上限：最多记忆最近 1024 个活跃域名
		if len(e.domain) >= 1024 {
			for k := range e.domain {
				delete(e.domain, k)
				break
			}
		}
		hMap = make(map[string]*nodeMetric)
		e.domain[host] = hMap
	}
	st, exists := hMap[nodeName]
	if !exists {
		st = &nodeMetric{}
		hMap[nodeName] = st
	}
	st.lastSeen = time.Now()
	st.samples++
	if !ok {
		st.failures++
		if st.emaMs == 0 {
			st.emaMs = 1500
		} else {
			st.emaMs = st.emaMs*0.6 + 1500*0.4
		}
		return
	}
	if st.failures > 0 {
		st.failures--
	}
	ms := float64(lat.Microseconds()) / 1000.0
	if st.emaMs == 0 {
		st.emaMs = ms
	} else {
		st.emaMs = st.emaMs*0.72 + ms*0.28
	}
}

// isTLSClientHello 判断切片头部是否为标准 TLS Record(0x16) + ClientHello(0x01) 幂等握手首帧。
func isTLSClientHello(b []byte) bool {
	return len(b) >= 6 && b[0] == 0x16 && b[1] == 0x03 && b[5] == 0x01
}

func isBypassType(t C.AdapterType) bool {
	switch t {
	case C.Direct, C.Reject, C.RejectDrop, C.Compatible, C.Pass, C.PassRule, C.Rematch, C.Dns:
		return true
	default:
		return false
	}
}

// veloxConn 包装获胜的 C.Conn 与已经抢回来的首包 ServerHello，完整实现 C.Conn 接口。
type veloxConn struct {
	*N.CachedConn
	origin C.Conn
}

var _ C.Conn = (*veloxConn)(nil)

func newVeloxConn(origin C.Conn, prefetched []byte) C.Conn {
	return &veloxConn{
		CachedConn: N.NewCachedConn(origin, prefetched),
		origin:     origin,
	}
}

func (v *veloxConn) Chains() C.Chain {
	return v.origin.Chains()
}

func (v *veloxConn) ProviderChains() C.Chain {
	return v.origin.ProviderChains()
}

func (v *veloxConn) AppendToChains(adapter C.ProxyAdapter) {
	v.origin.AppendToChains(adapter)
}

func (v *veloxConn) RemoteDestination() string {
	return v.origin.RemoteDestination()
}
