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
  自带 HTTP 控制口注入三种故障：丢写应答、新号静默（核验超时）、旧号滞留。
- **网关**（`gateway/app/`）：FastAPI + pymodbus 异步客户端（短连接、retries=0、
  超时语义确定）。换号状态机见 `drill.py`，Modbus 封装见 `bus.py`。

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

## API 一览

| 方法/路径 | 说明 |
|---|---|
| `GET /meters` · `GET /meters/{id}` | 表计状态（站号/采样状态/最近读数） |
| `POST /meters/{id}/sample` | 手动采样，返回读数及耗时 `elapsed_ms` |
| `POST /changes` | 发起换号：`{meter_id, new_station_id, verify_window_s?}` |
| `GET /changes` · `GET /changes/{id}` | 换号单状态、证据、时间线 |
| `POST /changes/{id}/recheck` | 只读复查（不写站号） |
| `GET/POST /simulators/{id}/state·faults·reset` | 样表故障注入代理（演示用） |

换号单状态：`verifying`（窗口内）→ `committed`（已改走新号）或
`pending_verification`（待核验，本表采样保持暂停）。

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
- Docker Compose 一键启动，`/docs` 演示

## 已验证

- `pytest`：8 项自测全部通过（正常提交、占用退回、丢应答仍提交、核验超时→待核验
  →静默期复查仍待核验→过期复查提交且只读、旧号滞留阻断提交、进行中拒绝第二单、
  未知表/单 404、后台采样器工作）
- 真实进程端到端（uvicorn + 两台样表进程，curl 驱动）：上述剧本逐步验证通过，
  含换号后新号采样、复查只读（写计数不变）、`/docs` 与 OpenAPI 可用

## 剩余工作

- 状态持久化（换号单/表计注册表目前内存态，重启丢失；可落 SQLite）
- 待核验单的人工回滚接口（旧号仍应答时的 abort 流程）
- 鉴权与操作审计（当前无登录，仅限演练内网）
- 多表并发换号的速率限制、核验窗口指数退避
- Docker 镜像未在本环境构建验证（无 Docker）；Compose 配置已经 YAML 语法校验
