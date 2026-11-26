# Mihomo-Velox 定制极速内核

基于开源 `MetaCubeX/mihomo v1.19.33` 深度定制的超低延迟代理内核，100% 兼容现有 `Clash Verge Rev` 客户端、全协议节点（`Shadowsocks` / `VMess` / `VLESS` / `Trojan` / `Hysteria2` 等）与 `TUN` 虚拟网卡模式。

## 核心魔改特性

1. **跨节点首包并发赛马（`tunnel/velox/racer.go`）**：
   - 当流量命中自动择优多节点组（`URLTest` / `Fallback` / `LoadBalance`）且识别为完整幂等的 `TLS ClientHello` 握手帧时，内核基于按域名 `UCB1` 强化学习雷达自动挑选 Top-3 存活节点并发投递首包（`0 ms` 双路齐发 + `40 ms` 第三路补发），谁最先抢回远端 `ServerHello` 谁瞬间接管，输掉的慢赛道在 `0 ms` 内立刻取消关闭，彻底消除跨海 SYN 丢包与长尾毛刺。
   - 严格保护超大/不完整 `ClientHello`（含 Chrome 后量子密钥扩展握手帧）与非 TLS 协议，自动无缝回退 Mihomo 原生路径。
2. **手动单节点防卡顿对冲（Single-Node Hedge）**：
   - 当用户手动固定在 `Selector` 的单一节点时，绝不擅自跨区切节点防止 AI/金融风控；主路发出 `55 ms` 仍未回包时自动发起同节点第二路对冲，既保 IP 地区纯净又消除偶发卡死。
3. **底层 Socket 与拨号器极致调优（`component/dialer`、`component/keepalive`）**：
   - 默认开启多 IP 并发抢连（`tcpConcurrent = true`），IPv4/IPv6 双栈回退超时从 `300 ms` 压缩至 `100 ms`。
   - 所有出站物理 TCP 连接自动禁用 Nagle 攒包算法（`TCP_NODELAY`）并扩容至 `4 MiB` 收发缓冲。
   - 默认启用 `180 s` 空闲保活 + `15 s` 探测心跳，防止光猫与运营商 NAT 静默回收热连接。
4. **随内核同生共死的内嵌零握手 `H2` 热池与实时示波台（`tunnel/velox/h2gateway.go`）**：
   - 无需额外部署第二个程序，随 `verge-mihomo.exe` 自动启停，默认监听 `http://127.0.0.1:17908`。
   - 实时加速仪表盘：`http://127.0.0.1:17908/velox`（同时在 Mihomo 原生控制接口暴露 `GET /velox` 遥测 JSON）。
   - 零握手 `TLS 1.3 + HTTP/2` 热池直通内存管道：`http://127.0.0.1:17908/go/https/<host>/<path>`。
   - 8 路并发 Range 切片下载：`http://127.0.0.1:17908/turbo?url=<目标URL>`。

## 环境变量开关

- `VELOX_DISABLE=1`：一键回退为纯原版 Mihomo 行为（关闭首包赛马与内嵌网关）。
- `VELOX_GATEWAY_ADDR=127.0.0.1:17908`：自定义内嵌零握手网关监听地址。

## 编译命令（Windows amd64，兼容 Clash Verge Rev `with_gvisor`）

```powershell
go build -tags "with_gvisor" -trimpath -ldflags "-s -w -X github.com/metacubex/mihomo/constant.Version=v1.19.33-velox" -o verge-mihomo.exe .
```
