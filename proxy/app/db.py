"""代理侧 SQLite 持久层：节点配置、当前路由、写入记录、切流事件、业务流队列。

写入记录一旦标记为已投递即代表"已送达某节点"，回执状态只能就地向原节点查询更新，
任何状态机代码都不会把同一条写入再投到另一个节点。

业务流键（stream_key）队列语义：
  * 带键写入先以 QUEUED 落库（target_node 为空 = 尚未投递），按 stream_seq 串行出队；
  * 出队那一刻才快照当时现役节点并转 PENDING，之后语义与无键写入完全一致；
  * 前一笔 ACKED 或 FAILED（确知未受理）才投递后一笔；TIMEOUT_UNCERTAIN 阻塞本键，
    向原节点核实（确认 ACKED 或确知未受理）后自动接续；
  * 代理重启后队列从本表恢复：重启时在途（PENDING）的带键写入回执已丢失、
    可能已送达，就地转 TIMEOUT_UNCERTAIN 阻塞所属流，绝不重投。
"""
from __future__ import annotations

import os
import time
from typing import Any

import aiosqlite

DB_PATH = os.environ.get("PROXY_DB", "/data/proxy.db")

# 写入状态机
QUEUED = "QUEUED"          # 已受理、在业务流队列中排队，尚未投递到任何节点
PENDING = "PENDING"        # 已送达/投递中，尚未拿到回执
ACKED = "ACKED"            # 已拿到原节点成功回执
TIMEOUT_UNCERTAIN = "TIMEOUT_UNCERTAIN"  # 写入已落库但回执超时/断线，结果不确定
FAILED = "FAILED"          # 节点明确拒绝（连接前失败/5xx），确知未受理

# 未完成（非终态）状态集合：业务流队首只在这些状态里找。
OPEN_STATES = (QUEUED, PENDING, TIMEOUT_UNCERTAIN)

# 单连接 + 单写锁，SQLite 写入串行化，避免 lock 竞争。
_conn: aiosqlite.Connection | None = None
_write_lock: Any = None


async def init_db() -> None:
    global _conn, _write_lock
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    _conn = aiosqlite.connect(DB_PATH)
    await _conn
    _write_lock = asyncio_lock()
    _conn.row_factory = aiosqlite.Row
    await _conn.execute("PRAGMA journal_mode=WAL")
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS nodes (
            name        TEXT PRIMARY KEY,
            base_url    TEXT NOT NULL,
            created_at  REAL NOT NULL
        )
        """
    )
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS route (
            id          INTEGER PRIMARY KEY CHECK (id = 1),
            active      TEXT NOT NULL,
            updated_at  REAL NOT NULL
        )
        """
    )
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS writes (
            id           TEXT PRIMARY KEY,
            target_node  TEXT NOT NULL,
            payload      TEXT NOT NULL,
            delay_hint   REAL NOT NULL DEFAULT 0,
            status       TEXT NOT NULL,
            status_detail TEXT NOT NULL DEFAULT '',
            created_at   REAL NOT NULL,
            updated_at   REAL NOT NULL,
            acked_at     REAL,
            stream_key   TEXT,
            stream_seq   INTEGER
        )
        """
    )
    # 兼容旧库：补齐业务流队列列（新库上面已带，这里按 PRAGMA 探测跳过）。
    cur = await _conn.execute("PRAGMA table_info(writes)")
    cols = {r["name"] for r in await cur.fetchall()}
    if "stream_key" not in cols:
        await _conn.execute("ALTER TABLE writes ADD COLUMN stream_key TEXT")
    if "stream_seq" not in cols:
        await _conn.execute("ALTER TABLE writes ADD COLUMN stream_seq INTEGER")
    # 同键序号唯一（兜底防并发错乱）；无键写入不受约束。
    await _conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_writes_stream_seq
        ON writes (stream_key, stream_seq) WHERE stream_key IS NOT NULL
        """
    )
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS events (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          REAL NOT NULL,
            kind        TEXT NOT NULL,
            message     TEXT NOT NULL
        )
        """
    )
    await _conn.commit()


def asyncio_lock() -> Any:
    import asyncio

    return asyncio.Lock()


async def register_node(name: str, base_url: str) -> None:
    async with _write_lock:
        await _conn.execute(
            "INSERT OR IGNORE INTO nodes (name, base_url, created_at) VALUES (?, ?, ?)",
            (name, base_url, time.time()),
        )
        # 已存在则更新地址（compose 重建容器场景）。
        await _conn.execute(
            "UPDATE nodes SET base_url = ? WHERE name = ?", (base_url, name)
        )
        cur = await _conn.execute("SELECT COUNT(*) AS c FROM route")
        row = await cur.fetchone()
        if row["c"] == 0:
            await _conn.execute(
                "INSERT INTO route (id, active, updated_at) VALUES (1, ?, ?)",
                (name, time.time()),
            )
        await _conn.commit()


async def get_active() -> str:
    cur = await _conn.execute("SELECT active FROM route WHERE id = 1")
    row = await cur.fetchone()
    return row["active"]


async def set_active(name: str) -> None:
    async with _write_lock:
        await _conn.execute(
            "UPDATE route SET active = ?, updated_at = ? WHERE id = 1",
            (name, time.time()),
        )
        await _conn.commit()


async def list_nodes() -> list[dict[str, Any]]:
    cur = await _conn.execute("SELECT name, base_url FROM nodes ORDER BY name")
    rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def node_url(name: str) -> str | None:
    cur = await _conn.execute("SELECT base_url FROM nodes WHERE name = ?", (name,))
    row = await cur.fetchone()
    return row["base_url"] if row else None


async def insert_write(
    write_id: str, target_node: str, payload: str, delay_hint: float
) -> None:
    async with _write_lock:
        await _conn.execute(
            "INSERT INTO writes (id, target_node, payload, delay_hint, status, "
            "status_detail, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                write_id,
                target_node,
                payload,
                delay_hint,
                PENDING,
                "delivered, awaiting ack",
                time.time(),
                time.time(),
            ),
        )
        await _conn.commit()


async def update_write_status(
    write_id: str, status: str, detail: str, acked: bool = False
) -> None:
    async with _write_lock:
        acked_at = time.time() if acked else None
        if acked:
            await _conn.execute(
                "UPDATE writes SET status = ?, status_detail = ?, updated_at = ?, "
                "acked_at = ? WHERE id = ?",
                (status, detail, time.time(), acked_at, write_id),
            )
        else:
            await _conn.execute(
                "UPDATE writes SET status = ?, status_detail = ?, updated_at = ? "
                "WHERE id = ?",
                (status, detail, time.time(), write_id),
            )
        await _conn.commit()


async def get_write(write_id: str) -> dict[str, Any] | None:
    cur = await _conn.execute("SELECT * FROM writes WHERE id = ?", (write_id,))
    row = await cur.fetchone()
    return dict(row) if row else None


# ---------------------------------------------------------------- 业务流队列

async def next_stream_seq(stream_key: str) -> int:
    """该键下一个受理序号（调用方需持有该键的内存锁，本函数在写锁内取号）。"""
    async with _write_lock:
        cur = await _conn.execute(
            "SELECT COALESCE(MAX(stream_seq), 0) + 1 AS n FROM writes "
            "WHERE stream_key = ?",
            (stream_key,),
        )
        row = await cur.fetchone()
        return int(row["n"])


async def enqueue_write(
    write_id: str, stream_key: str, seq: int, payload: str, delay_hint: float
) -> None:
    """带键写入落库即排队：target_node 为空表示尚未投递到任何节点。"""
    async with _write_lock:
        await _conn.execute(
            "INSERT INTO writes (id, target_node, payload, delay_hint, status, "
            "status_detail, created_at, updated_at, stream_key, stream_seq) "
            "VALUES (?, '', ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                write_id,
                payload,
                delay_hint,
                QUEUED,
                f"queued on stream {stream_key!r} seq={seq}, awaiting turn",
                time.time(),
                time.time(),
                stream_key,
                seq,
            ),
        )
        await _conn.commit()


async def mark_delivering(write_id: str, node: str) -> None:
    """出队投递：此刻才绑定节点（调用方传入的是出队时的现役节点）。"""
    async with _write_lock:
        await _conn.execute(
            "UPDATE writes SET status = ?, target_node = ?, status_detail = ?, "
            "updated_at = ? WHERE id = ? AND status = ?",
            (PENDING, node, "delivered, awaiting ack",
             time.time(), write_id, QUEUED),
        )
        await _conn.commit()


async def stream_head(stream_key: str) -> dict[str, Any] | None:
    """该键最早的未完成写入（QUEUED/PENDING/TIMEOUT_UNCERTAIN），即队首。"""
    cur = await _conn.execute(
        "SELECT * FROM writes WHERE stream_key = ? AND status IN (?, ?, ?) "
        "ORDER BY stream_seq LIMIT 1",
        (stream_key, *OPEN_STATES),
    )
    row = await cur.fetchone()
    return dict(row) if row else None


async def stream_open_all() -> list[dict[str, Any]]:
    """所有带键未完成写入（按键、序号排序），供状态页计算队列视图与阻塞链。"""
    cur = await _conn.execute(
        "SELECT id, stream_key, stream_seq, status, target_node FROM writes "
        "WHERE stream_key IS NOT NULL AND status IN (?, ?, ?) "
        "ORDER BY stream_key, stream_seq",
        OPEN_STATES,
    )
    rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def stream_keys_with_open() -> list[str]:
    """仍有未完成写入的业务流键（重启后恢复 worker 用）。"""
    cur = await _conn.execute(
        "SELECT DISTINCT stream_key FROM writes "
        "WHERE stream_key IS NOT NULL AND status IN (?, ?, ?) ORDER BY stream_key",
        OPEN_STATES,
    )
    rows = await cur.fetchall()
    return [r["stream_key"] for r in rows]


async def recover_after_restart() -> list[dict[str, Any]]:
    """代理重启恢复：把重启时仍在途（PENDING）的带键写入就地转 TIMEOUT_UNCERTAIN。

    进程已死、回执丢失，该写入可能已送达原节点——绝不重投，阻塞所属流，
    等待向原节点核实后接续。无键写入不在此处理（维持原有排空语义）。
    """
    async with _write_lock:
        cur = await _conn.execute(
            "SELECT id, stream_key, target_node FROM writes "
            "WHERE stream_key IS NOT NULL AND status = ?",
            (PENDING,),
        )
        rows = [dict(r) for r in await cur.fetchall()]
        for r in rows:
            await _conn.execute(
                "UPDATE writes SET status = ?, status_detail = ?, updated_at = ? "
                "WHERE id = ?",
                (
                    TIMEOUT_UNCERTAIN,
                    f"proxy restarted while delivering to {r['target_node']}; "
                    "ack lost, write may already be persisted there; "
                    "NOT re-delivered, verify against original node to unblock",
                    time.time(),
                    r["id"],
                ),
            )
        await _conn.commit()
    return rows


async def list_writes() -> list[dict[str, Any]]:
    cur = await _conn.execute("SELECT * FROM writes ORDER BY created_at DESC LIMIT 200")
    rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def add_event(kind: str, message: str) -> None:
    async with _write_lock:
        await _conn.execute(
            "INSERT INTO events (ts, kind, message) VALUES (?, ?, ?)",
            (time.time(), kind, message),
        )
        await _conn.commit()


async def list_events(limit: int = 30) -> list[dict[str, Any]]:
    cur = await _conn.execute(
        "SELECT ts, kind, message FROM events ORDER BY id DESC LIMIT ?", (limit,)
    )
    rows = await cur.fetchall()
    return [dict(r) for r in rows]
