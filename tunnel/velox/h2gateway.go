package velox

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// TunnelDialerFunc 抽象 Mihomo tunnel.Tunnel.HandleTCPConn，通过回调注入避免循环依赖。
// 内嵌零握手 H2 热池直接通过内存管道 net.Pipe() 将流量直通 Mihomo 规则引擎与跨节点赛马引擎，
// 完全省去本机 127.0.0.1:7897 环回 TCP 二次封装开销！
type TunnelDialerFunc func(conn net.Conn, metadata *C.Metadata)

// H2GatewayStats 记录内嵌零握手热池网关的运行统计。
type H2GatewayStats struct {
	ListenAddr     string `json:"listen_addr"`
	Running        bool   `json:"running"`
	TotalRequests  uint64 `json:"total_requests"`
	WarmPoolHits   uint64 `json:"warm_pool_hits"`
	TurboDownloads uint64 `json:"turbo_downloads"`
}

type embeddedGateway struct {
	mu             sync.Mutex
	listenAddr     string
	running        bool
	server         *http.Server
	client         *http.Client
	transport      *http.Transport
	dialTunnel     TunnelDialerFunc
	stopCh         chan struct{}
	totalReqs      atomic.Uint64
	warmHits       atomic.Uint64
	turboDownloads atomic.Uint64
}

var defaultGateway = &embeddedGateway{}

// StartEmbeddedGateway 随 Mihomo 内核同生共死地启动内嵌零握手 H2 加速与实时遥测网关（默认 127.0.0.1:17908）。
// 若端口已被占用仅记录提示日志，绝不阻塞或影响 Clash Verge 主进程启动。
func StartEmbeddedGateway(dialFn TunnelDialerFunc) {
	if defaultEngine.disabled || dialFn == nil {
		return
	}
	addr := os.Getenv("VELOX_GATEWAY_ADDR")
	if addr == "" {
		addr = "127.0.0.1:17908"
	}

	defaultGateway.mu.Lock()
	if defaultGateway.running {
		defaultGateway.mu.Unlock()
		return
	}
	defaultGateway.listenAddr = addr
	defaultGateway.dialTunnel = dialFn
	defaultGateway.stopCh = make(chan struct{})

	sessionCache := tls.NewLRUClientSessionCache(512)
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, targetAddr string) (net.Conn, error) {
			return dialViaInternalTunnel(dialFn, targetAddr)
		},
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			// 锁定紧凑 517B ClientHello，零分片直穿 1420B TUN 悬崖
			CurvePreferences:   []tls.CurveID{tls.X25519, tls.CurveP256},
			ClientSessionCache: sessionCache,
		},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   12,
		IdleConnTimeout:       120 * time.Second,
		TLSHandshakeTimeout:   8 * time.Second,
		ResponseHeaderTimeout: 12 * time.Second,
		DisableCompression:    true,
	}
	defaultGateway.transport = tr
	defaultGateway.client = &http.Client{
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		defaultGateway.mu.Unlock()
		log.Infoln("[VELOX] 内嵌网关监听 %s 失败（%v），跳过启动（内核跨节点赛马仍全局生效）", addr, err)
		return
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/stats", handleStatsHTTP)
	mux.HandleFunc("/velox", handleDashboardHTML)
	mux.HandleFunc("/", handleRootOrGo)
	mux.HandleFunc("/go/", handleGoRelay)
	mux.HandleFunc("/turbo", handleTurboDownload)

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	defaultGateway.server = srv
	defaultGateway.running = true
	defaultGateway.mu.Unlock()

	log.Infoln("[VELOX] 魔改加速内核已激活！跨节点首包赛马全局生效 | 内嵌零握手 H2 网关: http://%s/velox", addr)

	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Debugln("[VELOX] 内嵌网关退出: %v", err)
		}
	}()

	// 延迟 3 秒待 Mihomo 规则与代理全部加载就绪后，启动温和后台热点保活预热
	go defaultGateway.prewarmLoop()
}

// StopEmbeddedGateway 随内核关闭优雅释放内嵌网关资源。
func StopEmbeddedGateway() {
	defaultGateway.mu.Lock()
	if !defaultGateway.running {
		defaultGateway.mu.Unlock()
		return
	}
	defaultGateway.running = false
	close(defaultGateway.stopCh)
	srv := defaultGateway.server
	tr := defaultGateway.transport
	defaultGateway.mu.Unlock()

	if srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Shutdown(ctx)
		cancel()
	}
	if tr != nil {
		tr.CloseIdleConnections()
	}
}

func embeddedGatewayStats() H2GatewayStats {
	defaultGateway.mu.Lock()
	addr := defaultGateway.listenAddr
	running := defaultGateway.running
	defaultGateway.mu.Unlock()
	return H2GatewayStats{
		ListenAddr:     addr,
		Running:        running,
		TotalRequests:  defaultGateway.totalReqs.Load(),
		WarmPoolHits:   defaultGateway.warmHits.Load(),
		TurboDownloads: defaultGateway.turboDownloads.Load(),
	}
}

// dialViaInternalTunnel 使用零拷贝内存管道 net.Pipe() 直接将连接送入 Mihomo tunnel.HandleTCPConn，
// 自动触发规则分流与内核级跨节点首包并发赛马！
func dialViaInternalTunnel(dialFn TunnelDialerFunc, targetAddr string) (net.Conn, error) {
	host, portStr, err := net.SplitHostPort(targetAddr)
	if err != nil {
		return nil, err
	}
	portNum, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, err
	}

	clientSide, tunnelSide := net.Pipe()
	meta := &C.Metadata{
		NetWork: C.TCP,
		Type:    C.INNER,
		Host:    host,
		DstPort: uint16(portNum),
	}
	go dialFn(tunnelSide, meta)
	return clientSide, nil
}

func (g *embeddedGateway) prewarmLoop() {
	// 重点覆盖主流 AI 服务（Gemini / OpenAI / Claude）与高频开发站点，持续保持 TLS 1.3 + HTTP/2 热连接
	hotList := []string{
		"https://generativelanguage.googleapis.com/",
		"https://gemini.google.com/",
		"https://api.openai.com/",
		"https://chatgpt.com/",
		"https://api.anthropic.com/",
		"https://claude.ai/",
		"https://github.com/robots.txt",
		"https://www.google.com/generate_204",
	}
	warm := func() {
		var wg sync.WaitGroup
		for _, u := range hotList {
			wg.Add(1)
			go func(target string) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
				defer cancel()
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
				if err != nil {
					return
				}
				req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/134.0.0.0")
				resp, err := g.client.Do(req)
				if err != nil {
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}(u)
		}
		wg.Wait()
	}

	select {
	case <-time.After(3 * time.Second):
		warm()
	case <-g.stopCh:
		return
	}

	ticker := time.NewTicker(40 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-g.stopCh:
			return
		case <-ticker.C:
			warm()
		}
	}
}

func handleRootOrGo(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/" {
		handleDashboardHTML(w, r)
		return
	}
	http.NotFound(w, r)
}

func handleStatsHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	_ = json.NewEncoder(w).Encode(Stats())
}

// handleGoRelay 处理 /go/<scheme>/<host>/<path> 零握手持久化 H2/TLS1.3 转发。
func handleGoRelay(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/go/")
	parts := strings.SplitN(trimmed, "/", 3)
	if len(parts) < 2 || (parts[0] != "http" && parts[0] != "https") || parts[1] == "" {
		http.Error(w, "用法: /go/https/<host>/<path>", http.StatusBadRequest)
		return
	}
	subPath := "/"
	if len(parts) == 3 {
		subPath = "/" + parts[2]
	}
	targetURL := fmt.Sprintf("%s://%s%s", parts[0], parts[1], subPath)
	if r.URL.RawQuery != "" {
		targetURL += "?" + r.URL.RawQuery
	}

	defaultGateway.totalReqs.Add(1)
	t0 := time.Now()
	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	for k, vals := range r.Header {
		if strings.EqualFold(k, "Host") || strings.EqualFold(k, "Connection") {
			continue
		}
		for _, v := range vals {
			outReq.Header.Add(k, v)
		}
	}

	resp, err := defaultGateway.client.Do(outReq)
	if err != nil {
		http.Error(w, "VELOX 内核转发失败: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	if resp.ProtoMajor == 2 || time.Since(t0) < 300*time.Millisecond {
		defaultGateway.warmHits.Add(1)
	}
	for k, vals := range resp.Header {
		if strings.EqualFold(k, "Transfer-Encoding") || strings.EqualFold(k, "Connection") {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-Velox-Kernel", "mihomo-velox")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// handleTurboDownload 处理 /turbo?url=<URL> 8 路并发切片流式加速下载。
func handleTurboDownload(w http.ResponseWriter, r *http.Request) {
	targetURL := r.URL.Query().Get("url")
	if targetURL == "" {
		http.Error(w, "请通过 ?url= 指定下载地址", http.StatusBadRequest)
		return
	}
	defaultGateway.turboDownloads.Add(1)

	dialFn := defaultGateway.dialTunnel
	makeWorkerClient := func() *http.Client {
		return &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					return dialViaInternalTunnel(dialFn, addr)
				},
				TLSClientConfig: &tls.Config{
					MinVersion:       tls.VersionTLS12,
					CurvePreferences: []tls.CurveID{tls.X25519, tls.CurveP256},
					NextProtos:       []string{"http/1.1"},
				},
				ForceAttemptHTTP2:     false,
				DisableCompression:    true,
				TLSHandshakeTimeout:   4 * time.Second,
				ResponseHeaderTimeout: 5 * time.Second,
			},
		}
	}

	probeCli := makeWorkerClient()
	headReq, err := http.NewRequestWithContext(r.Context(), http.MethodHead, targetURL, nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	headResp, err := probeCli.Do(headReq)
	if err != nil {
		http.Error(w, "探针失败: "+err.Error(), http.StatusBadGateway)
		return
	}
	finalURL := headResp.Request.URL.String()
	totalSize := headResp.ContentLength
	canRange := strings.Contains(strings.ToLower(headResp.Header.Get("Accept-Ranges")), "bytes")
	_ = headResp.Body.Close()

	if !canRange || totalSize < 512*1024 {
		resp, err := probeCli.Get(finalURL)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
		return
	}

	const workers = 8
	chunkSz := int64(1024 * 1024)
	if adaptive := totalSize / (workers * 2); adaptive >= 256*1024 && adaptive < chunkSz {
		chunkSz = adaptive
	}

	type task struct {
		idx        int
		start, end int64
	}
	var tasks []task
	for off := int64(0); off < totalSize; off += chunkSz {
		end := off + chunkSz - 1
		if end >= totalSize {
			end = totalSize - 1
		}
		tasks = append(tasks, task{idx: len(tasks), start: off, end: end})
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(totalSize, 10))
	w.Header().Set("X-Velox-Mode", "KERNEL-TURBO-8X")
	w.WriteHeader(http.StatusOK)

	taskCh := make(chan task, len(tasks))
	for _, t := range tasks {
		taskCh <- t
	}
	close(taskCh)

	var (
		writeMu   sync.Mutex
		nextWrite = 0
		pending   = make(map[int][]byte)
		wg        sync.WaitGroup
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cli := makeWorkerClient()
			for t := range taskCh {
				var data []byte
				for attempt := 0; attempt < 3; attempt++ {
					cCtx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
					req, _ := http.NewRequestWithContext(cCtx, http.MethodGet, finalURL, nil)
					req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", t.start, t.end))
					resp, err := cli.Do(req)
					if err == nil {
						buf := make([]byte, t.end-t.start+1)
						_, err = io.ReadFull(resp.Body, buf)
						_ = resp.Body.Close()
						if err == nil {
							data = buf
							cancel()
							break
						}
					}
					cancel()
				}
				if data == nil {
					return
				}
				writeMu.Lock()
				pending[t.idx] = data
				for {
					blk, ok := pending[nextWrite]
					if !ok {
						break
					}
					_, _ = w.Write(blk)
					delete(pending, nextWrite)
					nextWrite++
				}
				writeMu.Unlock()
			}
		}()
	}
	wg.Wait()
}

// handleDashboardHTML 输出极简工业示波器风的内核加速实时状态页，方便浏览器或 Clash Verge 面板直接查看。
func handleDashboardHTML(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = io.WriteString(w, veloxDashboardHTML)
}

const veloxDashboardHTML = `<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<title>MIHOMO-VELOX // 内核实时加速遥测</title>
<style>
  body{background:#0b0d0e;color:#dce6e2;font-family:"Segoe UI","Microsoft YaHei",sans-serif;margin:0;padding:20px;
       background-image:linear-gradient(rgba(41,242,156,0.03) 1px,transparent 1px),linear-gradient(90deg,rgba(41,242,156,0.03) 1px,transparent 1px);background-size:28px 28px;}
  .wrap{max-width:980px;margin:0 auto;display:grid;gap:14px;}
  .head{background:#121618;border:1px solid #242c30;border-radius:6px;padding:14px 18px;display:flex;justify-content:space-between;align-items:center;}
  .head h1{margin:0;font-family:monospace;font-size:18px;color:#29f29c;letter-spacing:1px;}
  .grid{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;}
  .card{background:#121618;border:1px solid #242c30;border-radius:6px;padding:12px 14px;}
  .k{font-size:11px;color:#7b8c87;} .v{font-family:monospace;font-size:22px;font-weight:700;margin-top:4px;color:#29f29c;}
  .card.o .v{color:#ff9c38;} .card.c .v{color:#38d6f5;}
  table{width:100%;border-collapse:collapse;background:#121618;border:1px solid #242c30;border-radius:6px;overflow:hidden;font-family:monospace;font-size:13px;}
  th,td{padding:10px 12px;border-bottom:1px solid #1d2428;text-align:left;} th{color:#7b8c87;font-size:11px;}
</style>
</head>
<body>
<div class="wrap">
  <div class="head">
    <h1>MIHOMO-VELOX KERNEL ENGINE</h1>
    <span style="font-family:monospace;font-size:12px;color:#29f29c">● KERNEL RACING ACTIVE</span>
  </div>
  <div class="grid">
    <div class="card"><div class="k">内核首包并发赛马总计</div><div class="v" id="sTotal">0</div></div>
    <div class="card c"><div class="k">跨节点赛马 / 单节点对冲</div><div class="v" id="sSplit">0 / 0</div></div>
    <div class="card o"><div class="k">备用节点反超救场</div><div class="v" id="sWins">0</div></div>
    <div class="card"><div class="k">平均胜出首包 / H2热池</div><div class="v" id="sLat">-- ms</div></div>
  </div>
  <table>
    <thead><tr><th>目标域名</th><th>UCB1 当前锁定最快节点</th><th>实测均延迟</th><th>样本数</th><th>备选第二快节点</th></tr></thead>
    <tbody id="rows"><tr><td colspan="5" style="color:#7b8c87">等待流量经过内核自动学习...</td></tr></tbody>
  </table>
</div>
<script>
async function refresh(){
  try{
    const d = await fetch('/stats').then(r=>r.json());
    document.getElementById('sTotal').textContent = d.total_races;
    document.getElementById('sSplit').textContent = d.cross_node_races + ' / ' + d.single_node_hedge;
    document.getElementById('sWins').textContent = d.backup_wins + ' 次';
    document.getElementById('sLat').textContent = d.avg_win_latency_ms + 'ms / ' + d.h2_gateway.warm_pool_hits + '次';
    const tb = document.getElementById('rows');
    if(d.top_domains && d.top_domains.length){
      tb.innerHTML = d.top_domains.map(function(x){
        return '<tr><td>'+x.host+'</td><td style="color:#29f29c">'+x.best_node+'</td><td>'+x.avg_ms+' ms</td><td>'+x.samples+'</td><td style="color:#7b8c87">'+(x.runner_up||'-')+'</td></tr>';
      }).join('');
    }
  }catch(e){}
}
refresh(); setInterval(refresh, 1500);
</script>
</body>
</html>`
