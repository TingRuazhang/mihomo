package velox

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

// mockProxy 模拟一个具有可控延迟与关闭追踪的海外出站代理节点，用于验证跨节点首包并发赛马、
// 单节点对冲与输掉赛道的瞬时取消回收机制。
type mockProxy struct {
	name      string
	delay     time.Duration
	delays    []time.Duration // 按调用次序返回不同延迟，模拟单节点首路卡顿、对冲路极速的场景
	callCount atomic.Int32
	closedCnt atomic.Int32
	replyData []byte
}

func (m *mockProxy) Name() string                                             { return m.name }
func (m *mockProxy) Type() C.AdapterType                                      { return C.Shadowsocks }
func (m *mockProxy) Addr() string                                             { return "127.0.0.1:443" }
func (m *mockProxy) SupportUDP() bool                                         { return true }
func (m *mockProxy) ProxyInfo() C.ProxyInfo                                   { return C.ProxyInfo{} }
func (m *mockProxy) MarshalJSON() ([]byte, error)                             { return []byte("{}"), nil }
func (m *mockProxy) SupportUOT() bool                                         { return false }
func (m *mockProxy) IsL3Protocol(*C.Metadata) bool                            { return false }
func (m *mockProxy) Unwrap(*C.Metadata, bool) C.Proxy                         { return nil }
func (m *mockProxy) Close() error                                             { return nil }
func (m *mockProxy) Adapter() C.ProxyAdapter                                  { return m }
func (m *mockProxy) AliveForTestUrl(string) bool                              { return true }
func (m *mockProxy) DelayHistory() []C.DelayHistory                           { return nil }
func (m *mockProxy) ExtraDelayHistories() map[string]C.ProxyState             { return nil }
func (m *mockProxy) LastDelayForTestUrl(string) uint16                        { return uint16(m.delay.Milliseconds()) }
func (m *mockProxy) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	return uint16(m.delay.Milliseconds()), nil
}
func (m *mockProxy) ListenPacketContext(context.Context, *C.Metadata) (C.PacketConn, error) {
	return nil, C.ErrNotSupport
}

func (m *mockProxy) DialContext(ctx context.Context, meta *C.Metadata) (C.Conn, error) {
	idx := int(m.callCount.Add(1)) - 1
	d := m.delay
	if idx < len(m.delays) {
		d = m.delays[idx]
	}

	c1, c2 := net.Pipe()
	go func() {
		defer c2.Close()
		buf := make([]byte, 512)
		if _, err := c2.Read(buf); err != nil {
			return
		}
		select {
		case <-time.After(d):
			_, _ = c2.Write(m.replyData)
			_, _ = io.Copy(io.Discard, c2)
		case <-ctx.Done():
		}
	}()
	return newVeloxConn(&dummyCConn{
		ExtendedConn: N.NewExtendedConn(c1),
		chain:        C.Chain{m.name},
		onClose:      func() { m.closedCnt.Add(1) },
	}, nil), nil
}

type dummyCConn struct {
	N.ExtendedConn
	chain   C.Chain
	once    sync.Once
	onClose func()
}

func (d *dummyCConn) Close() error {
	if d.onClose != nil {
		d.once.Do(d.onClose)
	}
	return d.ExtendedConn.Close()
}
func (d *dummyCConn) Chains() C.Chain                 { return d.chain }
func (d *dummyCConn) ProviderChains() C.Chain         { return nil }
func (d *dummyCConn) AppendToChains(a C.ProxyAdapter) { d.chain = append(d.chain, a.Name()) }
func (d *dummyCConn) RemoteDestination() string       { return "mock" }

// TestCrossNodeFirstFlightRacePicksFastest 验证 3 个不同延迟的模拟海外节点同场首包赛马时，
// 延迟最低的节点必然胜出并无损透传其抢回来的 ServerHello 首包，同时输掉的慢连接立即被关闭释放。
func TestCrossNodeFirstFlightRacePicksFastest(t *testing.T) {
	eng := &engine{domain: make(map[string]map[string]*nodeMetric)}
	slow := &mockProxy{name: "US-Slow", delay: 3000 * time.Millisecond, replyData: []byte("SERVER_HELLO_SLOW")}
	fast := &mockProxy{name: "HK-Fast", delay: 18 * time.Millisecond, replyData: []byte("SERVER_HELLO_FAST")}
	mid := &mockProxy{name: "JP-Mid", delay: 1400 * time.Millisecond, replyData: []byte("SERVER_HELLO_MID")}

	fakeClientHello := []byte{0x16, 0x03, 0x01, 0x00, 0x05, 0x01, 0xaa, 0xbb, 0xcc, 0xdd}
	meta := &C.Metadata{Host: "api.openai.com", DstPort: 443}

	t0 := time.Now()
	conn, reply, winLane, winNode, _, err := eng.executeRace(
		context.Background(), "api.openai.com", meta, []C.Proxy{slow, fast, mid}, fakeClientHello, true,
	)
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatalf("跨节点赛马失败: %v", err)
	}
	defer conn.Close()

	if winNode != "HK-Fast" || winLane != 1 {
		t.Fatalf("预期 HK-Fast(lane 1) 反超 US-Slow(lane 0) 胜出，实际=%s(lane %d)", winNode, winLane)
	}
	if string(reply) != "SERVER_HELLO_FAST" {
		t.Fatalf("抢回的首包内容不符: %q", string(reply))
	}
	if elapsed > 120*time.Millisecond {
		t.Fatalf("未能及时甩开慢节点，耗时=%v", elapsed)
	}

	// 验证输掉的 3000ms 慢连接在 150ms 内被 AfterFunc 立即关闭，不会泄漏等待超时
	deadline := time.Now().Add(200 * time.Millisecond)
	for slow.closedCnt.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if slow.closedCnt.Load() == 0 {
		t.Fatalf("输掉赛马的慢节点连接未被即时关闭回收")
	}

	// 验证包装成 veloxConn 后首次 Read 无损吐出抢回来的首包字节
	vc := newVeloxConn(conn, reply)
	out := make([]byte, 64)
	n, err := vc.Read(out)
	if err != nil || string(out[:n]) != "SERVER_HELLO_FAST" {
		t.Fatalf("veloxConn 首包读取异常: n=%d data=%q err=%v", n, string(out[:n]), err)
	}

	// 验证 UCB1 已将 HK-Fast 排到 api.openai.com 首位
	ranked := eng.rankTopNodes("api.openai.com", []C.Proxy{slow, mid, fast}, meta, 3)
	if ranked[0].Name() != "HK-Fast" {
		t.Fatalf("UCB1 域名排序未锁定最快节点: got %s", ranked[0].Name())
	}
}

// TestSingleNodeHedgeSavesSlowPrimary 验证手动单节点（Selector）模式下，
// 当主路遭遇 SYN 丢包或卡顿（1500ms）时，55ms 后自动发射的同节点对冲路（15ms）能反超救场。
func TestSingleNodeHedgeSavesSlowPrimary(t *testing.T) {
	eng := &engine{domain: make(map[string]map[string]*nodeMetric)}
	flaky := &mockProxy{
		name:      "TW-Single",
		delays:    []time.Duration{1500 * time.Millisecond, 15 * time.Millisecond},
		replyData: []byte("SERVER_HELLO_HEDGE"),
	}
	fakeClientHello := []byte{0x16, 0x03, 0x01, 0x00, 0x05, 0x01, 0x11, 0x22, 0x33, 0x44}
	meta := &C.Metadata{Host: "claude.ai", DstPort: 443}

	t0 := time.Now()
	conn, reply, winLane, _, _, err := eng.executeRace(
		context.Background(), "claude.ai", meta, []C.Proxy{flaky, flaky}, fakeClientHello, false,
	)
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatalf("单节点对冲失败: %v", err)
	}
	defer conn.Close()

	if winLane != 1 {
		t.Fatalf("预期对冲赛道 #2 (lane 1) 反超救场，实际 winLane=%d", winLane)
	}
	if string(reply) != "SERVER_HELLO_HEDGE" {
		t.Fatalf("首包内容不符: %q", string(reply))
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("对冲未及时救场，总耗时=%v（主路卡顿 1500ms）", elapsed)
	}

	// 等被取消的主路退出后，校验统计的 emaMs 未被主动取消误记成 1500ms 故障惩罚
	time.Sleep(30 * time.Millisecond)
	eng.mu.RLock()
	st := eng.domain["claude.ai"]["TW-Single"]
	ema := st.emaMs
	fails := st.failures
	eng.mu.RUnlock()
	if fails != 0 || ema > 200 {
		t.Fatalf("主动取消慢赛道不应污染节点统计: fails=%d ema=%.1fms", fails, ema)
	}
}

// TestRaceTCPConnRejectsNonTLSAndIncompleteRecord 验证非 TLS 流量与残缺半包 ClientHello 均安全回退原生路径且不丢字节。
func TestRaceTCPConnRejectsNonTLSAndIncompleteRecord(t *testing.T) {
	p := &mockProxy{name: "HK-01", delay: 10 * time.Millisecond, replyData: []byte("OK")}
	meta := &C.Metadata{Host: "example.com", DstPort: 80}

	// 1. 纯 HTTP 明文流量应返回 handled=false 且不消费入站字节
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	httpReq := []byte("GET / HTTP/1.1\r\nHost: example.com\r\n\r\n")
	go func() { _, _ = c1.Write(httpReq) }()

	bc := N.NewBufferedConn(c2)
	_, _ = bc.Peek(1)
	var mu sync.Mutex
	_, _, handled, _ := RaceTCPConn(context.Background(), p, meta, bc, &mu)
	if handled {
		t.Fatalf("纯 HTTP 流量不应触发 TLS 赛马")
	}
	got := make([]byte, len(httpReq))
	if _, err := io.ReadFull(bc, got); err != nil || !bytes.Equal(got, httpReq) {
		t.Fatalf("回退原生路径后入站 HTTP 数据被破坏: got=%q err=%v", string(got), err)
	}

	// 2. 声明长度为 5000 字节（超缓冲上限）的 TLS ClientHello 应安全回退原生流程
	c3, c4 := net.Pipe()
	defer c3.Close()
	defer c4.Close()
	oversizeHdr := []byte{0x16, 0x03, 0x01, 0x13, 0x88, 0x01, 0x00, 0x00} // 0x1388 = 5000
	go func() { _, _ = c3.Write(oversizeHdr) }()

	bc2 := N.NewBufferedConn(c4)
	_, _ = bc2.Peek(len(oversizeHdr))
	_, _, handled2, _ := RaceTCPConn(context.Background(), p, meta, bc2, &mu)
	if handled2 {
		t.Fatalf("超大不完整 TLS Record 应安全回退原生流程")
	}
}
