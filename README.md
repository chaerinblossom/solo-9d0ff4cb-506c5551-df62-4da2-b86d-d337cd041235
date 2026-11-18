# 写入切流反向代理（FastAPI + SQLite）

值班工程师更新服务节点时，用本系统把写入流量从旧节点切到备用节点。核心保证：

- **不中断已送达的写入**：每个写入在投递前快照现役节点并持久化绑定，切流只改路由表，
  不取消在途请求；回执仍从**原送达节点**读取，连续多次切流也不打断它。
- **不重复投递**：代理对任何写入只发一次。连接失败标 `FAILED`、读超时/断线标
  `TIMEOUT_UNCERTAIN`，都**不会**自动改投另一节点；后端两侧写入 ID 集合永不相交。
- **探测失败保持旧路由**：切流前先探目标节点 `/healthz`，失败返回 409，路由表不变。
- **超时显式不确定**：写入已在后端落库但回执超时（读超时/断线）时返回 504 +
  `TIMEOUT_UNCERTAIN`，页面醒目提示，可事后点"向原节点查询"核实，由原节点就地更正状态。

## 业务流键（可选，stream_key）

同一业务流的写入需要保序时（如切流期间第二笔不能先于第一笔被下游处理），提交时带上
`stream_key`：

- **受理即排队**：带键写入落库（`QUEUED`）后立即返回 **202**，网页可连续提交同键多笔；
  队列本体在 SQLite，代理重启后自动恢复接续。
- **同键严格串行**：每个键一个串行 worker，按受理顺序（`stream_seq`）投递——
  前一笔 **ACKED** 或 **FAILED**（确知未受理）才投递后一笔；不同键互不阻塞。
- **不确定即阻塞**：前一笔 `TIMEOUT_UNCERTAIN`（超时/断线/代理重启丢回执）时本键阻塞，
  后续保留排队，页面与 `/api/status` 显示**阻塞写入 ID**；点"向原节点查询"核实
  （确认回执，或原节点确知无此写入 = 确知未受理）后队列**自动接续**。
  可能已送达的写入**绝不重投**。
- **出队才定路由**：排队期间切流的，待投递写入在出队那一刻快照当时现役节点；
  已投递的仍绑定原节点，不受切流影响。
- **无键写入维持原有行为**：直接投递、同步等回执，不进入任何队列。

## 目录结构

```
backend/            模拟写入后端（两个实例，各自 SQLite 保存收到的写入）
  app/main.py       慢回执 delay、健康故障注入 /control/fault、/healthz、/records
  Dockerfile
proxy/              FastAPI 反向代理 + 切流控制台
  app/main.py       代理、切流、探测、在途/排空跟踪、业务流串行 worker、故障注入透传
  app/db.py         SQLite 持久层（nodes / route / writes(含流队列) / events）
  app/dashboard.html 切流网页（现役节点、排空状态、业务流队列、写入记录、事件日志）
  Dockerfile
docker-compose.yml  一键启动 proxy + backend-a + backend-b（含健康检查与数据卷）
scripts/selftest.py 纯标准库端到端自测（69 项断言）
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 控制台： http://localhost:8080/
```

- 后端各自把写入保存在卷 `backend-a-data` / `backend-b-data` 的 `/data/writes.db`；
  代理状态在卷 `proxy-data` 的 `/data/proxy.db`。
- 想演练回执超时，可把 compose 里 `WRITER_READ_TIMEOUT` 调小（如 `2`）后重建。

## 不用 Docker 的本地运行（开发/自测）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r proxy/requirements.txt        # 后端依赖相同
mkdir -p .run/data
NODE_NAME=A BACKEND_DB=$PWD/.run/data/a.db \
  python -m uvicorn app.main:app --app-dir backend --port 8001 &
NODE_NAME=B BACKEND_DB=$PWD/.run/data/b.db \
  python -m uvicorn app.main:app --app-dir backend --port 8002 &
NODE_A_NAME=A NODE_B_NAME=B \
BACKEND_A_URL=http://127.0.0.1:8001 BACKEND_B_URL=http://127.0.0.1:8002 \
PROXY_DB=$PWD/.run/data/proxy.db \
  python -m uvicorn app.main:app --app-dir proxy --port 8080
```

## 网页操作演练

1. 慢回执延迟填 `10` 秒，点"投递写入"，在请求返回前立刻点另一节点的"切换流量"；
2. 观察：现役节点立即变更；旧节点卡片显示 **DRAINING 排空中** 与在途写入 ID；
   慢请求结束后仍由旧节点回执，写入只存在于旧节点；
3. 点某节点"注入健康故障"后再向它切流：收到 409 拦截提示，现役节点不变；
4. "拉取 A/B 的记录"可对比两个后端各自 SQLite 中保存的写入；
5. 超时写入显示红色 **TIMEOUT_UNCERTAIN**，点"向原节点查询"可核实真实落库情况；
6. **业务流键演练**：填入流键（如 `order-1`），延迟填 `10` 秒连点两次"投递写入"
   （再删掉延迟补几笔），观察：首笔在途时后续显示"排队中 QUEUED"并被前一笔阻塞；
   此时切流，第二笔出队后落到新现役节点；若首笔超时变红，队列卡片显示
   **⛔ 阻塞写入 ID**，点该笔"向原节点查询"核实后，整键自动接续投递。

## HTTP 接口（代理 8080）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/writes?delay=秒` | 投递写入。无键：同步等回执（201/502/504）；body 带 `"stream_key"`：202 受理排队，按序投递 |
| POST | `/api/switch` | body `{"target":"B"}`；探测失败 409 并保持旧路由 |
| GET  | `/api/status` | 现役节点、健康、排空/在途、业务流队列（含阻塞写入 ID）、全部写入与事件 |
| GET  | `/api/writes/{id}/refresh` | 向**原送达节点**查询回执并就地更新状态；核实成功会唤醒所属流队列 |
| GET  | `/api/nodes/{name}/records` | 透传该后端自己保存的写入记录 |
| POST | `/api/nodes/{name}/fault` | 注入/解除健康故障 `{"on": true|false}` |

带键写入响应示例（202）：

```json
{"id": "…", "stream_key": "order-1", "stream_seq": 3, "status": "QUEUED", "queued": true}
```

## 自测

```bash
python -I scripts/selftest.py            # 自动拉起 3 个进程，跑完即清理
```

覆盖：普通写入无重复、慢回执在途切流、探测失败保旧路由、连续再次切流不打断在途写入、
读超时 504 不确定且不补投（事后向原节点核实可转 ACKED）、两侧后端记录不相交且与代理一一对应；
业务流键：同键串行且不同键互不阻塞、排队期间切流采用出队时现役节点、前一笔超时阻塞后续并
显示阻塞 ID（核实后自动接续）、代理崩溃重启后队列接续且已送达不重投、前一笔 FAILED 连续放行、
并发同键提交序号唯一且投递顺序 == 受理顺序。

## 关键环境变量

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `WRITER_READ_TIMEOUT` | 30 | 等回执读超时秒数，超时即结果不确定 |
| `CONNECT_TIMEOUT` | 3 | 连接超时，连接失败视为未送达 `FAILED` |
| `PROBE_TIMEOUT` | 2.5 | 切流健康探测超时 |
| `STREAM_BLOCK_WAIT` | 30 | 流队列阻塞时的兜底重查周期（秒），核实唤醒为即时事件 |
| `BACKEND_A_URL` / `BACKEND_B_URL` | 本地 8001/8002 | 两个后端地址 |
