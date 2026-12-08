# 泵站 Modbus 换号演练网关

泵站仪表改了 Modbus 站号、写入应答却可能没回来——本系统用 FastAPI 做网关，
接两台本地样例表，**真实走 Modbus TCP** 读序列号/读数、写站号，演练"安全换号"：

> 只有**旧号不再应答**且**新号读到同一序列号**，才改走新号；
> 证据不足标为**待核验**，复查**只读**，绝不再写站号。

## 架构

```
                ┌──────────────┐   Modbus TCP    ┌─────────────────┐
  值班员 ──────▶ │ FastAPI 网关  │ ──────────────▶ │ 样表 meter-a     │
   (/docs)      │  :8000       │ ──────────────▶ │ 站号1  :1502     │
                │  换号状态机   │                 │ 控制口 :9001     │
                │  后台采样器   │                 └─────────────────┘
                └──────────────┘                 ┌─────────────────┐
                        │        故障注入代理 ───▶ │ 样表 meter-b     │
                        └─────────────────────── │ 站号2  :1502     │
                                                  └─────────────────┘
```

- **样表**（`simulator/meter_sim.py`）：asyncio Modbus TCP 服务器。保持寄存器 0-3 放
  8 字符序列号、寄存器 10 放站号（可写）；输入寄存器 0-2 放流量/压力/温度。
  自带 HTTP 控制口注入五种故障：丢写应答、新号静默（核验超时）、旧号滞留、
  丢读应答、读应答延迟（模拟应答迟到）。每个 Modbus 请求都记一笔收发记录
  （连接号、对端端口、事务号、站号、功能码、寄存器范围、收到/发出时间、结果），
  控制口 `GET /control/trace` 可查。
- **网关**（`gateway/app/`）：FastAPI + pymodbus 异步客户端（短连接、retries=0、
  超时语义确定）。换号状态机见 `drill.py`，Modbus 封装见 `bus.py`；
  读超时取证使用 `bus.probe_serial`——自选事务号、自己开 TCP 连接，能精确锁定一笔请求。

## 启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

本地无 Docker 时：

```bash
pip install -r requirements-dev.txt
cd simulator && METER_ID=meter-a SERIAL=PMTR0001 STATION_ID=1 MODBUS_PORT=11502 CONTROL_PORT=19001 python meter_sim.py &
cd simulator && METER_ID=meter-b SERIAL=PMTR0002 STATION_ID=2 MODBUS_PORT=11503 CONTROL_PORT=19002 python meter_sim.py &
cd gateway && uvicorn app.main:app --port 8000
```

## 演练剧本（/docs 或 curl）

```bash
# 1. 看表：两台表在采样式工作
curl localhost:8000/meters

# 2. 占用退回：新号已被占用 -> 409，原表照常采样
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":2}'

# 3. 正常换号 1 -> 7：提交，采样改走新号
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":7}'

# 4. 丢应答演练：写已生效但应答丢失 -> write_response=timeout，证据充分仍提交
curl -X POST localhost:8000/simulators/meter-b/faults -H 'Content-Type: application/json' \
     -d '{"drop_write_responses":true}'
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-b","new_station_id":8}'

# 5. 核验超时演练：新号静默 6s，窗口 2s -> 待核验；本表采样暂停(409)，
#    另一台表采样照常（响应含读数与耗时）；静默期过后只读复查 -> 提交
curl -X POST localhost:8000/simulators/meter-a/faults -H 'Content-Type: application/json' \
     -d '{"new_id_silent_seconds":6}'
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":9,"verify_window_s":2}'
curl -X POST localhost:8000/meters/meter-b/sample        # 核验未结束也可采样
curl -X POST localhost:8000/changes/CHG-XXXX/recheck     # 只读复查
```

## 读超时取证（值班员分清"表收没收到请求、有没有发回应答"）

样表读超时后，用取证接口复现一次并分别取证：**网关侧**（连没连上、有没有在时限内
收到应答）与**样表侧**（收到过这笔请求吗、最终有没有发应答）。

```bash
# 1. 正常取证：meter-a，应答时限 800ms
curl -X POST localhost:8000/evidence -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","response_deadline_ms":800}'

# 2. 丢读应答：表收到请求但不回 -> gateway.on_time=false，样表记录 response_state=dropped
curl -X POST localhost:8000/simulators/meter-b/faults -H 'Content-Type: application/json' \
     -d '{"drop_read_responses":true}'
curl -X POST localhost:8000/evidence -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-b","response_deadline_ms":300,"trace_settle_ms":100}'

# 3. 应答迟到：表 1s 后才回，时限 250ms -> 网关判 timeout；
#    取证当下样表侧"待确认"，延迟期满后凭编号补查（不重发请求）
curl -X POST localhost:8000/simulators/meter-b/faults -H 'Content-Type: application/json' \
     -d '{"read_response_delay_s":1.0}'
EV=$(curl -s -X POST localhost:8000/evidence -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-b","response_deadline_ms":250,"trace_settle_ms":150}' \
     | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')
sleep 1.5
curl -X POST localhost:8000/evidence/$EV/lookup
# 补查后：样表侧 confirmed（已发应答、delay_ms=1000），网关侧仍 on_time=false

# 4. 跨连接同事务号：三笔请求都指定事务号 4242（中间可插一笔巡检读数）
for _ in 1 2; do
  curl -X POST localhost:8000/evidence -H 'Content-Type: application/json' \
       -d '{"meter_id":"meter-b","response_deadline_ms":800,"transaction_id":4242}'
done
# 每笔的 meter_trace.records 只有 1 条，且 peer_port == 该笔 gateway.local_port
```

## API 一览

| 方法/路径 | 说明 |
|---|---|
| `GET /meters` · `GET /meters/{id}` | 表计状态（站号/采样状态/最近读数） |
| `POST /meters/{id}/sample` | 手动采样，返回读数及耗时 `elapsed_ms` |
| `POST /changes` | 发起换号：`{meter_id, new_station_id, verify_window_s?}` |
| `GET /changes` · `GET /changes/{id}` | 换号单状态、证据、时间线 |
| `POST /changes/{id}/recheck` | 只读复查（不写站号） |
| `POST /evidence` | 读超时取证：`{meter_id, response_deadline_ms, transaction_id?, trace_settle_ms?}` |
| `GET /evidence` · `GET /evidence/{id}` | 取证记录（网关判定 + 样表收发记录 + 时间线） |
| `POST /evidence/{id}/lookup` | 凭取证编号补查样表收发记录；不重发请求、不改网关原判定 |
| `GET/POST /simulators/{id}/state·faults·reset` | 样表故障注入代理（演示用；`trace` 直连样表控制口） |

换号单状态：`verifying`（窗口内）→ `committed`（已改走新号）或
`pending_verification`（待核验，本表采样保持暂停）。

取证单状态：`confirmed`（样表侧收发已确认）/ `pending_confirmation`（证据暂缺，
可凭编号补查）/ `not_applicable`（网关未连上，样表无本笔记录）。
`gateway.on_time` 一经落定不再改写；补查只补充样表侧事实。

## 已实现

- 两台本地样表，真实 Modbus TCP：读序列号（保持寄存器 0-3）、读数（输入寄存器
  0-2）、写站号（寄存器 10，FC 0x06）
- 值班员选表+新站号；新号被占用（全厂注册表唯一 + 总线探测双重检查）即退回，
  原表照常采样
- 发出改号后暂停该表采样（后台采样器 + 手动采样都暂停）
- 提交条件：旧号不应答 **且** 新号序列号与预检一致；否则窗口耗尽标为待核验
- 复查只读：重复取证，绝不重写站号（自测用样表写计数器断言）
- 另一台表的采样在核验未结束时可提交，响应含读数与耗时
- 故障注入：丢写应答 / 新号静默（核验超时）/ 旧号滞留；换号单含完整证据与时间线
- 读超时取证：选表 + 应答时限，按当前站号经 Modbus TCP 读一次序列号；
  返回网关连接结果、是否按时收到应答（`gateway.on_time`），以及样表对这笔请求的
  收发记录（`meter_trace`）
- 收敛到"这一笔"：网关自选事务号并记录本地端口，按 本地端口 + 事务号 + 时间窗
  三重索引锁定样表记录；巡检或另一笔试读即便事务号相同也不会误认
- 证据暂缺标 `pending_confirmation`；`POST /evidence/{id}/lookup` 凭编号补查，
  只查样表控制口、绝不重发 Modbus 请求；样表迟回的包不会把网关超时改成成功
- 取证沿用同表互斥锁与换号暂停规则（换号演练中的表返回 409）
- 样表可注入丢读应答、读应答延迟（迟到包仍会记入收发记录）
- Docker Compose 一键启动，`/docs` 演示

## 已验证

- `pytest`：16 项自测全部通过（原 8 项 + 取证 8 项）。取证自测覆盖：按时应答、
  丢读应答（网关超时但样表确认收到）、应答迟到后补查不改网关判定且不重发、
  待确认→补查落定、跨连接同事务号（三笔 + 巡检共 4 笔记录按连接区分）、
  换号暂停期间拒绝取证、未知表/未知取证编号 404、网关未连上/样表控制口不可达
- 真实进程端到端（uvicorn + 两台样表进程，curl 驱动）实测：
  - 正常取证 EV-0001：`response_state=ok`、`on_time=true`、round_trip 0.7ms，
    样表记录 1 笔 `sent`，`peer_port` 与 `gateway.local_port` 一致
  - 丢读应答 EV-0002：`on_time=false`、样表 1 笔 `dropped`，请求确实到达
  - 应答迟到 EV-0003（1s 延迟 / 250ms 时限）：取证当下 `timeout` +
    `pending_confirmation`；补查后样表 `confirmed`、`delay_ms=1000`，
    网关仍 `timeout`/`on_time=false`；样表 `requests_received=2`（EV-0002 一笔 +
    EV-0003 一笔），补查未新增请求
  - 跨连接同事务号 4242：EV-0004/0005/0006 与一笔巡检共 4 条样表记录（4 个连接）；
    每笔取证的 `meter_trace.records` 恰为 1 条，`peer_port` 各自对应
  - 换号演练中取证 -> 409；待确认后补查落定（EV-0007）
  - `/docs` 与 OpenAPI 可用，含 `/evidence` 三个端点与查询参数

## 剩余工作

- 状态持久化（换号单/取证单/表计注册表目前内存态，重启丢失；可落 SQLite）
- 待核验单的人工回滚接口（旧号仍应答时的 abort 流程）
- 鉴权与操作审计（当前无登录，仅限演练内网）
- 多表并发换号的速率限制、核验窗口指数退避
- 取证事务号由网关自选，理论上仍可能与同表另一笔在极窄时间窗内撞号；
  当前靠"本地端口 + 时间窗"兜底，若需更强保证可把端口也写进样表记录索引
- 样表收发记录为内存环形日志（512 条），重启丢失；跨主机部署时两端时钟需同源
  （当前按同机 2s 容差匹配）
- Docker 镜像未在本环境构建验证（无 Docker）；Compose 配置已做 YAML 语法校验
