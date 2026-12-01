# 冷库温度采样服务

冷库旧温控器的特点：收到一条 UDP 查询只回一条温度数据，**回包里没有请求编号**。
因此响应只能按「本地端口 + 设备地址」二元组匹配到请求，本服务的端口池正是围绕这个约束实现的。

## 组成

| 服务 | 说明 |
| --- | --- |
| `api` | FastAPI 采样服务，从固定 UDP 端口池发查询 |
| `thermostat-1` / `thermostat-2` | 模拟的旧温控器，应答延迟可调 |

## 启动

```bash
docker compose up --build
```

API 监听 `http://127.0.0.1:8000`（交互文档在 `/docs`）。

## API

| 接口 | 说明 |
| --- | --- |
| `GET /sample?device=thermostat-1` | 采样。`200` 返回温度；`404` 未知设备；`409` 该设备无可用端口（忙，立即返回）；`504` 查询超时 |
| `GET /devices` | 设备列表 |
| `GET /pool` | 端口池状态（在途查询、尚未发出的查询、隔离中的 (端口, 设备)、匹配/丢弃/发送受阻计数），调试用 |
| `GET /healthz` | 健康检查 |

成功响应示例：

```json
{"device": "thermostat-1", "temperature": -18.13, "unit": "celsius", "port": 5002, "latency_ms": 201.3}
```

`504` 有两种，凭 `detail` 区分：

- 报文**已交给内核**却没等到回包：`did not answer within ...; port 5001 quarantined ...`
- 报文**还没发出**就到了时限：`could not be sent (local send buffer blocked); port pair released, nothing queued`

## 端口池语义

1. **一个端口可同时查不同设备**——回包按源地址区分。
2. **同一设备的在途查询必须用不同端口**——同一端口上同一设备的两条回包无法区分。
3. **查询已发出但超时后进入隔离期**：在可配置的隔离期内，丢弃该设备发往原端口的迟到回包，并暂停用该端口查它；**其他设备照常使用这个端口**。
4. **查询还没发出就超时**：返回 504，不进入隔离、不留下待发报文，**立即释放**这台设备与该源端口的配对。
5. 该设备没有任何可用端口时**立即返回 409（忙）**，不排队。

### 发送语义（为什么不再用 `DatagramTransport.sendto`）

`asyncio` 的 `DatagramTransport.sendto` 在套接字不可写时**不会报错**：它把报文丢进用户态缓冲区就返回，
稍后才在写就绪时真正发出。于是可能出现「先超时返回、之后才发出旧查询」，旧查询的回包又被当成
下一次采样的新读数。本服务的端口池改为直接操作非阻塞 `socket`：

- `socket.sendto` 返回即表示报文**已交给内核**，才把该查询标记为「已发出」，此后才接受回包；
- 内核返回 `EAGAIN`/`ENOBUFS` 表示**什么都没排入**，在**同一个查询时限**内重试，时限内恢复可写就继续采样；
- 时限用完仍未发出：撤销这次发送意图（没有用户态缓冲可残留），立即释放配对，返回 504；
- 已发出的查询超时、或调用方中断（如 HTTP 客户端断开）时：照旧隔离，`/pool` 的 `quarantined` 显示的就是实际隔离；
- 同端口上其他设备的查询不受影响，照常收包。

> 注意：隔离期应配置得比温控器最大应答延迟更长，否则迟到的回包可能在隔离期结束后到达，被误认为新查询的响应（无请求编号协议的固有限制）。

## 配置（api 服务环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DEVICES` | 两个本地模拟器 | JSON：`{"名字": "主机:端口"}` |
| `PORT_POOL` | `5001-5005` | 端口池，支持 `5001-5005` 或 `5001,5003` 写法 |
| `QUERY_TIMEOUT_SECONDS` | `2.0` | 查询时限：**等发包 + 等回包共用一个时限** |
| `QUARANTINE_SECONDS` | `30.0` | 已发出却超时后的隔离期 |

compose 中演示值为超时 `1.0s`、隔离 `8.0s`。

## 模拟温控器

环境变量：`LISTEN_PORT`、`RESPONSE_DELAY_SECONDS`（应答延迟）、`RESPONSE_JITTER_SECONDS`（抖动）、`TEMP_BASE`、`TEMP_VAR`。

运行时可向温控器 UDP 端口发控制命令调整延迟（compose 已把 9101/9102 映射到宿主机）：

```bash
# 把 thermostat-1 的应答延迟改为 5 秒（触发 API 超时与隔离）
python3 -c "import socket; s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.sendto(b'SET_DELAY 5', ('127.0.0.1', 9101)); print(s.recvfrom(64)[0])"
```

控制命令：`SET_DELAY <秒>`、`GET_DELAY`、`PING`。其他任意报文都视为温度查询。

## 手动验证

```bash
curl 'http://127.0.0.1:8000/sample?device=thermostat-1'

# 并发打满同一设备（池 5 个端口：5 个成功，其余 409）
seq 10 | xargs -P10 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
  'http://127.0.0.1:8000/sample?device=thermostat-1'

# 把 thermostat-1 延迟调到 5s -> 采样返回 504，随后查看 /pool 中的隔离状态
curl 'http://127.0.0.1:8000/pool'
```

## 演示：发送受阻与恢复

本地 UDP 套接字写受阻（发送缓冲区满 / 邻居未解析等）很难在真实路由上稳定复现，因此提供两个
故障注入脚本：`scripts/blocked_send_demo_api.py` 只在**内核边界**（`PoolPort._socket_sendto`）
注入 `EAGAIN`，其余代码（重试节奏、共享时限、发送标记、隔离/释放、`/pool`）全部是生产实现；
`scripts/blocked_send_check.py` 只通过现有 HTTP API 断言行为。

用 compose 起服务（`api` 在 8000 端口照常跑），再用可选 profile 起故障注入实例（8001 端口，
单端口池 5001，启动 1s 后将 (5001, thermostat-1) 的发送阻塞 8s）：

```bash
docker compose --profile blocked-send up --build blocked-api
python3 scripts/blocked_send_check.py --base http://127.0.0.1:8001
```

预期：

1. 阻塞窗口内 `GET /sample?device=thermostat-1` → `504`，`detail` 为 `could not be sent ...`，
   耗时约等于查询时限（1s）；`/pool` 中 5001 的 `quarantined` 为空，`blocked_send_attempts` 持续增长；
2. 同一窗口内 `GET /sample?device=thermostat-2` → `200`，用的也是端口 5001；
3. 窗口结束（套接字恢复可写）后，同一个 (5001, thermostat-1) 立刻恢复采样，`200`，无需等隔离期。

不用 Docker 时也可以在宿主机直接跑：两个模拟器分别 `LISTEN_PORT=9101/9102 python3 -m simulator.thermostat`，
再以同样环境变量启动 `python3 scripts/blocked_send_demo_api.py`。

## 冒烟测试

部署运行后执行（纯标准库，无额外依赖）：

```bash
python3 scripts/smoke_test.py
```

覆盖：基本采样、未知设备 404、同设备并发受池大小限制（超出即 409）、超时转 504 并记录隔离、
隔离期内其他设备正常、同设备换端口可用、迟到回包被丢弃、隔离期结束后恢复。

## 单元测试

端口池的确定性测试（真实回环 UDP + 在 `sendto` 边界注入 `EAGAIN`），无需 Docker：

```bash
python3 -m unittest discover -s tests -v
```

覆盖：正常采样、发送受阻后在时限内恢复、时限内始终不可写时立即释放且不留下待发报文、
发包与回包共享同一时限、已发出超时隔离并丢弃迟到回包、同端口其他设备在隔离期间正常收包、
发包前到达的报文不会被匹配、池满立即 409、取消后已发出的查询仍隔离、启动失败时套接字全部释放。

## 说明与限制

- 设备地址在 API 启动时解析一次并固定（回包按源地址匹配）；设备容器重建导致 IP 变化时需重启 api。
- 端口池状态在进程内存中，api 只能单 worker 运行。
- 两个设备名解析到同一 `IP:端口` 时会被视为同一设备（共享在途/隔离状态）。
- 发送受阻的重试以 `10ms` 为间隔（不暴露为环境变量），在同一个查询时限内进行；时限一到就不再尝试，
  因此不存在“超时后才发出”的报文。
- `docker-compose.yml` 里的 `blocked-api` 只是演示用的故障注入实例，仅通过 `blocked-send` profile 启动，
  不影响正常部署。
