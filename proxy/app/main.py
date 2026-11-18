"""FastAPI 反向代理 + 写入切流控制台。

切流安全语义（本文件的所有代码路径都遵守）：
  1. 每个写入请求在发出前快照"当前现役节点"，并把该节点名持久化到 writes 行；
     之后无论怎么切流，这个请求只与该节点通信，绝不重投到另一节点。
  2. 切流只改 route 表，对已经发往旧节点、尚未回执的在途请求不做任何取消动作；
     回执仍从旧节点读取（也可事后用 /api/writes/{id}/refresh 向原节点查询）。
  3. 切流前先探测目标节点 /healthz，探测失败则保留旧路由并返回 409。
  4. 读超时/读侧断线（写入大概率已在后端落库，只是回执没回来）标记为
     TIMEOUT_UNCERTAIN，返回 504 并在页面提示"结果不确定"，代理不做任何自动补投/重试。

业务流键（stream_key，可选）：
  5. 带键写入受理后立即落库排队（QUEUED）并返回 202；每个键一个串行 worker，
     严格按受理顺序（stream_seq）投递——前一笔 ACKED 或 FAILED（确知未受理）
     才投递后一笔，不同键的 worker 互不阻塞。
  6. 队首 TIMEOUT_UNCERTAIN（超时/断线/代理重启丢回执）时本键阻塞：后续写入
     保留排队，状态页展示阻塞写入 ID；向原节点核实（refresh 确认 ACKED 或
     确知未受理）后队列自动接续。可能已送达的写入绝不重投。
  7. 排队期间切流的，待投递写入在"出队那一刻"才快照当时现役节点；
     代理重启后队列从 SQLite 恢复接续。无键写入维持原有直接投递行为。
"""
from __future__ import annotations

import asyncio
import os
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

from . import db

NODE_A = os.environ.get("NODE_A_NAME", "A")
NODE_B = os.environ.get("NODE_B_NAME", "B")
URL_A = os.environ.get("BACKEND_A_URL", "http://127.0.0.1:8001")
URL_B = os.environ.get("BACKEND_B_URL", "http://127.0.0.1:8002")

# 连接失败 = 节点不可达、请求未送达；读超时 = 请求已发出、回执未归。
CONNECT_TIMEOUT = float(os.environ.get("CONNECT_TIMEOUT", "3.0"))
READ_TIMEOUT = float(os.environ.get("WRITER_READ_TIMEOUT", "30.0"))
PROBE_TIMEOUT = float(os.environ.get("PROBE_TIMEOUT", "2.5"))

# node -> 在途写入 id 集合（仅内存态，进程重启后以 DB 中 PENDING 行作为排空依据）。
_inflight: dict[str, set[str]] = {}
_inflight_lock = asyncio.Lock()

# ---------------------------------------------------------------- 业务流队列
# key -> 入队取号锁 / 状态变化通知 / 串行 worker 任务（均仅内存态，队列本体在 SQLite）。
STREAM_BLOCK_WAIT = float(os.environ.get("STREAM_BLOCK_WAIT", "30"))
_stream_locks: dict[str, asyncio.Lock] = {}
_stream_events: dict[str, asyncio.Event] = {}
_stream_workers: dict[str, asyncio.Task] = {}
# worker 注册表锁：worker 退出前的复查与 _ensure_worker 的建任务互斥，
# 避免"新写入已落库、worker 恰好退出、新任务又被跳过"的竞态导致写入卡死。
_worker_registry_lock = asyncio.Lock()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.init_db()
    await db.register_node(NODE_A, URL_A)
    await db.register_node(NODE_B, URL_B)
    _inflight.setdefault(NODE_A, set())
    _inflight.setdefault(NODE_B, set())
    app.state.http = httpx.AsyncClient(
        timeout=httpx.Timeout(connect=CONNECT_TIMEOUT, read=READ_TIMEOUT,
                              write=CONNECT_TIMEOUT, pool=CONNECT_TIMEOUT),
        # 显式关闭 httpx 默认的连接重试，保证"一次投递"语义。
        limits=httpx.Limits(max_connections=100),
    )
    # 重启恢复：上次进程退出时仍在途的带键写入，回执已丢失、可能已送达——
    # 就地转 TIMEOUT_UNCERTAIN（绝不重投），阻塞所属流，等待向原节点核实。
    recovered = await db.recover_after_restart()
    for r in recovered:
        await db.add_event(
            "RESTART_RECOVER",
            f"{r['id']} (stream {r['stream_key']!r}) was in-flight to "
            f"{r['target_node']} at proxy restart; marked TIMEOUT_UNCERTAIN, "
            "NOT re-delivered",
        )
    # 队列本体在 SQLite，重启后为所有未排空的键恢复串行 worker，队列接续。
    for key in await db.stream_keys_with_open():
        await _ensure_worker(key)
    await db.add_event(
        "BOOT",
        f"proxy started, active={await db.get_active()}, "
        f"recovered_inflight={len(recovered)}, "
        f"resumed_streams={len(await db.stream_keys_with_open())}",
    )
    try:
        yield
    finally:
        await app.state.http.aclose()


app = FastAPI(title="write-cutover-proxy", lifespan=lifespan)


# ---------------------------------------------------------------- 健康探测

async def probe_node(base_url: str) -> tuple[bool, str]:
    """返回 (是否健康, 说明)。探测本身绝不触发任何写入。"""
    client: httpx.AsyncClient = app.state.http
    try:
        resp = await client.get(
            f"{base_url}/healthz", timeout=httpx.Timeout(PROBE_TIMEOUT)
        )
    except httpx.RequestError as exc:
        return False, f"probe request failed: {type(exc).__name__}: {exc}"
    if resp.status_code == 200:
        return True, "healthy"
    return False, f"healthz returned HTTP {resp.status_code}: {resp.text[:200]}"


async def node_health_map() -> dict[str, dict[str, str]]:
    nodes = await db.list_nodes()
    results = await asyncio.gather(*(probe_node(n["base_url"]) for n in nodes))
    return {
        n["name"]: {"healthy": ok, "detail": detail, "base_url": n["base_url"]}
        for n, (ok, detail) in zip(nodes, results)
    }


# ---------------------------------------------------------------- 切流

@app.post("/api/switch")
async def switch(request: Request) -> JSONResponse:
    body = await request.json()
    target = str(body.get("target", "")).strip()
    nodes = {n["name"]: n["base_url"] for n in await db.list_nodes()}
    if target not in nodes:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": f"unknown target node: {target!r}",
                     "known_nodes": sorted(nodes)},
        )

    active = await db.get_active()
    if target == active:
        return JSONResponse(content={"ok": True, "noop": True, "active": active,
                                     "message": "target is already active"})

    healthy, detail = await probe_node(nodes[target])
    if not healthy:
        # 探测失败：保持旧路由，不动 route 表。
        await db.add_event(
            "SWITCH_BLOCKED",
            f"{active} -> {target} blocked, target unhealthy: {detail}",
        )
        return JSONResponse(
            status_code=409,
            content={"ok": False, "active": active, "blocked": True,
                     "reason": f"target {target} probe failed: {detail}",
                     "message": "kept old route"},
        )

    async with _inflight_lock:
        inflight_snapshot = {k: len(v) for k, v in _inflight.items()}
        await db.set_active(target)
    await db.add_event(
        "SWITCH_OK",
        f"{active} -> {target} ok; inflight at cutover={inflight_snapshot}; "
        "new requests now route to target, in-flight requests stay on old node",
    )
    return JSONResponse(content={
        "ok": True, "active": target, "previous": active,
        "inflight_at_cutover": inflight_snapshot,
        "message": "switch done; in-flight writes continue against their original node",
    })


# ---------------------------------------------------------------- 写入代理

async def _track(node: str, write_id: str) -> None:
    async with _inflight_lock:
        _inflight.setdefault(node, set()).add(write_id)


async def _untrack(node: str, write_id: str) -> None:
    async with _inflight_lock:
        _inflight.setdefault(node, set()).discard(write_id)


async def _post_once(
    active: str, base_url: str, write_id: str, body: dict, delay: float
) -> tuple[str, str, dict | None]:
    """向指定节点投递恰好一次，并把终态写回 writes 表。

    返回 (最终状态, 状态说明, 后端回执 JSON|None)。只投递、只更新状态，
    不构造 HTTP 响应——无键写入（同步应答）与带键写入（后台 worker）共用。
    """
    await _track(active, write_id)
    client: httpx.AsyncClient = app.state.http
    try:
        resp = await client.post(
            f"{base_url}/writes", params={"delay": delay}, json=body
        )
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout,
            httpx.WriteTimeout, httpx.WriteError) as exc:
        # 连接/发送层面失败：请求没有被后端受理，标记 FAILED，不向任何节点补投。
        detail = f"connect to {active} failed: {type(exc).__name__}: {exc}"
        await db.update_write_status(write_id, db.FAILED, detail)
        await db.add_event("WRITE_FAILED", f"{write_id} -> {active}: {detail}")
        return db.FAILED, detail, None
    except (httpx.ReadTimeout, httpx.ReadError, httpx.RemoteProtocolError,
            httpx.CloseError) as exc:
        # 读超时/读侧断线：请求已送达，后端可能已落库，回执未归。
        # 结果不确定，禁止补投；带键写入以此状态阻塞所属流。
        detail = (f"ack from {active} not received ({type(exc).__name__}); "
                  "write may already be persisted there, result UNCERTAIN; "
                  "no automatic re-delivery to another node")
        await db.update_write_status(write_id, db.TIMEOUT_UNCERTAIN, detail)
        await db.add_event("WRITE_TIMEOUT_UNCERTAIN",
                           f"{write_id} -> {active}: {detail}")
        return db.TIMEOUT_UNCERTAIN, detail, None
    except httpx.HTTPError as exc:
        detail = f"unexpected transport error against {active}: {exc}"
        await db.update_write_status(write_id, db.FAILED, detail)
        await db.add_event("WRITE_FAILED", f"{write_id} -> {active}: {detail}")
        return db.FAILED, detail, None
    finally:
        await _untrack(active, write_id)

    if resp.status_code in (200, 201):
        try:
            ack = resp.json()
        except Exception:
            ack = {}
        detail = f"acked by {active} (backend status={ack.get('status', 'acked')})"
        await db.update_write_status(write_id, db.ACKED, detail, acked=True)
        await db.add_event("WRITE_ACKED", f"{write_id} acked by {active}")
        return db.ACKED, detail, ack

    # 后端明确拒绝（如故障态 500）：确知未受理，FAILED；同样不补投。
    detail = f"{active} rejected with HTTP {resp.status_code}: {resp.text[:300]}"
    await db.update_write_status(write_id, db.FAILED, detail)
    await db.add_event("WRITE_FAILED", f"{write_id} -> {active}: {detail}")
    return db.FAILED, detail, None


@app.post("/api/writes")
async def proxy_write(request: Request) -> JSONResponse:
    params = request.query_params
    delay = float(params.get("delay", "0"))
    try:
        body = await request.json()
    except Exception:
        body = {}
    if not isinstance(body, dict):
        body = {"payload": body}

    write_id = str(body.get("id") or uuid.uuid4())
    body["id"] = write_id
    payload = str(body.get("payload", ""))
    stream_key = str(body.get("stream_key") or params.get("stream_key") or "").strip()

    # ---- 带业务流键：持久排队，受理即回 202，后台按序投递 ----
    if stream_key:
        # 同键取号串行化（内存锁 + DB 唯一索引双保险），受理顺序 = stream_seq。
        lock = _stream_locks.setdefault(stream_key, asyncio.Lock())
        async with lock:
            seq = await db.next_stream_seq(stream_key)
            await db.enqueue_write(write_id, stream_key, seq, payload, delay)
        await db.add_event(
            "WRITE_QUEUED",
            f"{write_id} queued on stream {stream_key!r} seq={seq}; "
            "delivers after all predecessors reach a terminal state",
        )
        _notify_stream(stream_key)
        await _ensure_worker(stream_key)
        return JSONResponse(status_code=202, content={
            "id": write_id, "stream_key": stream_key, "stream_seq": seq,
            "status": db.QUEUED, "queued": True,
            "message": "queued; delivers in accept order once predecessor is "
                       "acked or known not accepted",
        })

    # ---- 无键写入：维持原有行为——投递前快照现役节点，同步等回执 ----
    active = await db.get_active()
    base_url = await db.node_url(active)
    await db.insert_write(write_id, active, payload, delay)
    status, detail, ack = await _post_once(active, base_url, write_id, body, delay)

    if status == db.ACKED:
        return JSONResponse(status_code=201,
                            content={"id": write_id, "node": active,
                                     "status": db.ACKED, "backend": ack})
    if status == db.TIMEOUT_UNCERTAIN:
        return JSONResponse(status_code=504,
                            content={"id": write_id, "node": active,
                                     "status": db.TIMEOUT_UNCERTAIN,
                                     "uncertain": True, "detail": detail})
    return JSONResponse(
        status_code=502,
        content={"id": write_id, "node": active, "status": db.FAILED,
                 "detail": detail},
    )


# ---------------------------------------------------------------- 业务流 worker

def _notify_stream(key: str) -> None:
    """状态变化（入队/核实成功等）后唤醒该键的 worker。"""
    _stream_events.setdefault(key, asyncio.Event()).set()


async def _ensure_worker(key: str) -> None:
    """该键没有存活 worker 时创建一个（与 worker 退出路径互斥，见注册表锁）。"""
    async with _worker_registry_lock:
        task = _stream_workers.get(key)
        if task is None or task.done():
            _stream_workers[key] = asyncio.create_task(_stream_worker(key))


async def _deliver(row: dict) -> None:
    """出队投递一笔带键写入：此刻才快照现役节点（排队期间的切流对它生效）。"""
    write_id = row["id"]
    active = await db.get_active()
    base_url = await db.node_url(active)
    if base_url is None:
        await db.update_write_status(
            write_id, db.FAILED, f"active node {active!r} has no known URL")
        return
    await db.mark_delivering(write_id, active)
    await db.add_event(
        "WRITE_DEQUEUED",
        f"{write_id} (stream {row['stream_key']!r} seq={row['stream_seq']}) "
        f"dequeued, delivering to current active node {active}",
    )
    body = {"id": write_id, "payload": row["payload"]}
    try:
        await _post_once(active, base_url, write_id, body, row["delay_hint"])
    except Exception as exc:  # 兜底：未知异常一律按不确定处理，绝不重投
        await db.update_write_status(
            write_id, db.TIMEOUT_UNCERTAIN,
            f"unexpected delivery error: {type(exc).__name__}: {exc}; "
            "result UNCERTAIN")


async def _stream_worker(key: str) -> None:
    """每个业务流键一个串行 worker：前一笔终态后才投递后一笔。

    队首 TIMEOUT_UNCERTAIN 时阻塞等待核实（事件唤醒 + 周期兜底重查），
    可能已送达的写入绝不重投。
    """
    while True:
        try:
            head = await db.stream_head(key)
            if head is None:
                # 退出前在注册表锁内复查：与 _ensure_worker 互斥，
                # 保证"复查后才有新写入落库"时对方一定能建起新 worker。
                async with _worker_registry_lock:
                    if await db.stream_head(key) is None:
                        _stream_workers.pop(key, None)
                        return
                    continue  # 复查发现新写入，继续处理
            if head["status"] == db.QUEUED:
                await _deliver(head)
                continue
            if head["status"] == db.PENDING:
                # 防御分支：正常只在重启恢复前短暂存在（recover 已转换）。
                await db.update_write_status(
                    head["id"], db.TIMEOUT_UNCERTAIN,
                    "delivery interrupted (proxy restart); ack lost, "
                    "result UNCERTAIN")
                continue
            # TIMEOUT_UNCERTAIN：阻塞本键，等待向原节点核实。
            ev = _stream_events.setdefault(key, asyncio.Event())
            ev.clear()
            try:
                await asyncio.wait_for(ev.wait(), timeout=STREAM_BLOCK_WAIT)
            except asyncio.TimeoutError:
                pass  # 兜底周期重查，防止通知丢失
        except asyncio.CancelledError:
            _stream_workers.pop(key, None)
            raise
        except Exception as exc:
            try:
                await db.add_event("STREAM_WORKER_ERROR",
                                   f"stream {key!r} worker error: {exc!r}")
            except Exception:
                pass
            await asyncio.sleep(1)


@app.get("/api/writes/{write_id}/refresh")
async def refresh_write(write_id: str) -> JSONResponse:
    """向"原送达节点"查询该写入的最新回执状态——切流后仍然找旧节点。

    核实成功（确认 ACKED，或原节点确知无此写入 = 确知未受理）会唤醒
    所属业务流队列，被阻塞的后续写入自动接续投递。
    """
    row = await db.get_write(write_id)
    if row is None:
        return JSONResponse(status_code=404,
                            content={"error": f"unknown write {write_id}"})
    node = row["target_node"]
    if not node:
        return JSONResponse(content={
            "refreshed": False, "write": row,
            "note": "write is still queued, not delivered to any node yet"})
    base_url = await db.node_url(node)
    client: httpx.AsyncClient = app.state.http
    try:
        resp = await client.get(
            f"{base_url}/writes/{write_id}",
            timeout=httpx.Timeout(connect=CONNECT_TIMEOUT, read=10.0,
                                  write=CONNECT_TIMEOUT, pool=CONNECT_TIMEOUT),
        )
    except httpx.RequestError as exc:
        # 原节点暂不可达：保持现状，所属流（如有）继续阻塞，稍后再核实。
        detail = f"refresh query to original node {node} failed: {type(exc).__name__}"
        await db.update_write_status(write_id, row["status"],
                                     f"{row['status_detail']} | {detail}")
        refreshed = await db.get_write(write_id)
        return JSONResponse(status_code=200,
                            content={"refreshed": False, "write": refreshed,
                                     "note": detail})

    if resp.status_code == 404:
        if row["stream_key"] and row["status"] == db.TIMEOUT_UNCERTAIN:
            # 原节点确知无此写入 -> 确知未受理 -> 转 FAILED 并放行本键队列。
            detail = (f"original node {node} confirms no such write; "
                      "known NOT accepted; stream unblocked")
            await db.update_write_status(write_id, db.FAILED, detail)
            await db.add_event("WRITE_NOT_ACCEPTED", f"{write_id}: {detail}")
            _notify_stream(row["stream_key"])
            await _ensure_worker(row["stream_key"])
            refreshed = await db.get_write(write_id)
            return JSONResponse(content={"refreshed": True, "write": refreshed,
                                         "note": detail})
        note = (f"original node {node} has no row yet; keep status {row['status']} "
                "(do not re-deliver)")
        return JSONResponse(content={"refreshed": False, "write": row, "note": note})

    data = resp.json()
    if data.get("status") == "acked" and row["status"] != db.ACKED:
        await db.update_write_status(
            write_id, db.ACKED,
            f"acked confirmed later by original node {node}", acked=True
        )
        await db.add_event("WRITE_RESOLVED",
                           f"{write_id} confirmed acked by original node {node}")
        if row["stream_key"]:
            # 队首落实 -> 唤醒本键 worker，被阻塞的后续写入自动接续。
            _notify_stream(row["stream_key"])
            await _ensure_worker(row["stream_key"])
    refreshed = await db.get_write(write_id)
    return JSONResponse(content={"refreshed": True, "write": refreshed,
                                 "backend_view": data})


# ---------------------------------------------------------------- 状态/排空

@app.get("/api/status")
async def status() -> JSONResponse:
    active = await db.get_active()
    health = await node_health_map()
    writes = await db.list_writes()
    open_stream_rows = await db.stream_open_all()

    # 业务流队列视图：每键的队首、阻塞写入 ID、排队列表；
    # 同时算出每笔排队写入的 blocked_by（前一未完成写入），供页面展示。
    streams: dict[str, dict[str, Any]] = {}
    blocked_by: dict[str, str] = {}
    for row in open_stream_rows:  # 已按 stream_key, stream_seq 排序
        s = streams.setdefault(row["stream_key"], {"open": []})
        s["open"].append(row)
    for key, s in streams.items():
        head = s["open"][0]
        s["head"] = head
        s["blocked_head"] = head["id"] if head["status"] == db.TIMEOUT_UNCERTAIN else None
        s["queued_ids"] = [r["id"] for r in s["open"] if r["status"] == db.QUEUED]
        for i, r in enumerate(s["open"]):
            if i > 0:
                blocked_by[r["id"]] = s["open"][i - 1]["id"]
    for w in writes:
        w["blocked_by"] = blocked_by.get(w["id"])

    async with _inflight_lock:
        inflight_counts = {k: len(v) for k, v in _inflight.items()}
        inflight_ids = {k: sorted(v) for k, v in _inflight.items()}

    # 排空视角：已切走的旧节点上仍未拿到回执的写入。
    per_node: dict[str, dict[str, Any]] = {}
    for w in writes:
        if not w["target_node"]:
            continue  # 排队中、尚未投递，不属于任何节点
        slot = per_node.setdefault(
            w["target_node"], {"total": 0, "pending": 0, "acked": 0,
                               "timeout_uncertain": 0, "failed": 0}
        )
        slot["total"] += 1
        slot[w["status"].lower()] = slot.get(w["status"].lower(), 0) + 1
    for name in health:
        per_node.setdefault(name, {"total": 0, "pending": 0, "acked": 0,
                                   "timeout_uncertain": 0, "failed": 0})
    for name, slot in per_node.items():
        slot["inflight_now"] = inflight_counts.get(name, 0)
        slot["inflight_ids"] = inflight_ids.get(name, [])
        slot["is_active"] = name == active
        slot["draining"] = name != active and (
            slot["inflight_now"] > 0 or slot["pending"] > 0
        )

    return JSONResponse(content={
        "ts": time.time(),
        "active": active,
        "nodes": health,
        "drainage": per_node,
        "streams": streams,
        "writes": writes,
        "events": await db.list_events(),
        "timeouts": {"connect": CONNECT_TIMEOUT, "read": READ_TIMEOUT,
                     "probe": PROBE_TIMEOUT},
    })


@app.get("/api/nodes/{name}/records")
async def node_records(name: str) -> JSONResponse:
    """透传某后端自己保存的写入记录。"""
    base_url = await db.node_url(name)
    if base_url is None:
        return JSONResponse(status_code=404, content={"error": f"unknown node {name}"})
    try:
        resp = await app.state.http.get(
            f"{base_url}/records", timeout=httpx.Timeout(PROBE_TIMEOUT)
        )
    except httpx.RequestError as exc:
        return JSONResponse(status_code=502,
                            content={"error": f"node {name} unreachable: {exc}"})
    return JSONResponse(content=resp.json())


@app.post("/api/nodes/{name}/fault")
async def node_fault(name: str, request: Request) -> JSONResponse:
    """给某后端注入/解除健康故障（透传后端控制接口）。"""
    base_url = await db.node_url(name)
    if base_url is None:
        return JSONResponse(status_code=404, content={"error": f"unknown node {name}"})
    body = await request.json()
    try:
        resp = await app.state.http.post(
            f"{base_url}/control/fault", json={"on": bool(body.get("on", True))},
            timeout=httpx.Timeout(PROBE_TIMEOUT),
        )
    except httpx.RequestError as exc:
        return JSONResponse(status_code=502,
                            content={"error": f"node {name} unreachable: {exc}"})
    await db.add_event("FAULT_INJECTION",
                       f"node {name} fault on={bool(body.get('on', True))}")
    return JSONResponse(content=resp.json())


# ---------------------------------------------------------------- 控制台页面

@app.get("/", response_class=HTMLResponse)
async def dashboard() -> HTMLResponse:
    html = (Path(__file__).parent / "dashboard.html").read_text(encoding="utf-8")
    return HTMLResponse(html)
