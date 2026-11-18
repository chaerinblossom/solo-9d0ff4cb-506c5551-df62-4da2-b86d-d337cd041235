#!/usr/bin/env python3
"""端到端自测（仅依赖标准库）：用临时目录拉起两个后端 + 一个代理并逐项核验。

覆盖：
  1. 普通写入落现役节点，备用节点无该写入（无重复投递）；
  2. 慢回执写入在途时切流：切流立即生效，新请求走新节点，
     在途写入仍由旧节点回执，且只存在于旧节点；
  3. 目标节点健康故障时切流被拦截（409），旧路由保持；
  4. 连续两次切流都不打断各自的在途写入（再次切流安全）；
  5. 回执超时：返回 504 + TIMEOUT_UNCERTAIN，不自动补投；
     事后向"原送达节点"查询可确认其实已落库并回执；
  6. 全量核对：两侧后端写入 ID 集合不相交，每条写入恰好出现一次；
  7. 业务流键：同键写入严格串行（前一笔未确认后一笔不投递），不同键互不阻塞；
  8. 排队期间切流：待投递写入出队时采用当时的现役节点；
  9. 前一笔回执超时 -> 后续保留排队并显示阻塞写入 ID，核实成功后自动接续；
 10. 代理重启：队列从 SQLite 接续，可能已送达的写入不重投，核实后续投；
 11. 前一笔确知未受理（FAILED）-> 后续立即接续投递，故障解除后同键恢复成功；
 12. 并发同键提交：受理序号唯一，投递顺序与受理顺序一致；
 13. 终态全量核对：带键写入全部终态，两侧后端记录仍不相交、一一对应。

用法:
  python3 -I scripts/selftest.py [--python /path/to/venv/python]
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PASS, FAIL = 0, 0
RESULTS: list[tuple[bool, str]] = []


def check(cond: bool, name: str, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        RESULTS.append((True, f"PASS  {name}" + (f"  ({detail})" if detail else "")))
        print(f"  \033[32mPASS\033[0m  {name} {detail}")
    else:
        FAIL += 1
        RESULTS.append((False, f"FAIL  {name}  {detail}"))
        print(f"  \033[31mFAIL\033[0m  {name} {detail}")


def http(method: str, url: str, body: dict | None = None, timeout: float = 30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def wait_ready(url: str, timeout: float = 20) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            time.sleep(0.3)
    return False


def wait_status(proxy: str, write_id: str, expect: str, timeout: float = 15) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        _, s = http("GET", f"{proxy}/api/status")
        for w in s["writes"]:
            if w["id"] == write_id:
                if w["status"] == expect:
                    return w
        time.sleep(0.15)
    raise AssertionError(f"write {write_id} never reached status {expect}")


class SlowPost(threading.Thread):
    def __init__(self, proxy: str, delay: float, payload: str):
        super().__init__(daemon=True)
        self.proxy, self.delay, self.payload = proxy, delay, payload
        self.result: tuple[int, dict] | None = None
        self.write_id: str | None = None

    def run(self):
        self.result = http("POST", f"{self.proxy}/api/writes?delay={self.delay}",
                           {"payload": self.payload}, timeout=30)
        if self.result:
            self.write_id = self.result[1].get("id")


class KeyedPost(threading.Thread):
    """并发提交带业务流键的写入（受理即 202 返回）。"""

    def __init__(self, proxy: str, delay: float, payload: str, key: str):
        super().__init__(daemon=True)
        self.proxy, self.delay, self.payload, self.key = proxy, delay, payload, key
        self.result: tuple[int, dict] | None = None

    def run(self):
        self.result = http(
            "POST", f"{self.proxy}/api/writes?delay={self.delay}",
            {"payload": self.payload, "stream_key": self.key}, timeout=30)


def backend_ids(work: Path, node: str) -> list[str]:
    """直接读后端 SQLite，按插入顺序（rowid）返回写入 ID。"""
    con = sqlite3.connect(work / f"{node.lower()}.db")
    try:
        return [r[0] for r in con.execute("SELECT id FROM writes ORDER BY rowid")]
    finally:
        con.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--python", default=sys.executable)
    args = ap.parse_args()

    work = Path(tempfile.mkdtemp(prefix="cutover-selftest-"))
    logs = work / "logs"
    logs.mkdir()
    procs: list[subprocess.Popen] = []
    ports = {"proxy": 18000, "A": 18001, "B": 18002}
    proxy = f"http://127.0.0.1:{ports['proxy']}"

    def spawn(kind: str, app_dir: Path, env: dict, port: int) -> None:
        log = open(logs / f"{kind}.log", "ab")
        p = subprocess.Popen(
            [args.python, "-I", "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(port), "--app-dir", str(app_dir)],
            env={**os.environ, **env}, stdout=log, stderr=subprocess.STDOUT,
        )
        procs.append(p)

    proxy_env = {
        "NODE_A_NAME": "A", "NODE_B_NAME": "B",
        "BACKEND_A_URL": f"http://127.0.0.1:{ports['A']}",
        "BACKEND_B_URL": f"http://127.0.0.1:{ports['B']}",
        "PROXY_DB": str(work / "proxy.db"),
        "WRITER_READ_TIMEOUT": "2", "CONNECT_TIMEOUT": "2", "PROBE_TIMEOUT": "2",
    }

    def start_proxy() -> None:
        spawn("proxy", ROOT / "proxy", proxy_env, ports["proxy"])

    def restart_proxy(hard: bool = True) -> None:
        """杀掉代理进程并用同一 SQLite 重新拉起（hard=SIGKILL 模拟崩溃丢回执）。"""
        proc = procs[-1]
        if hard:
            proc.kill()
        else:
            proc.terminate()
        proc.wait(timeout=10)
        start_proxy()

    try:
        print("== 启动两个后端 + 代理（读回执超时 2s，便于演练超时场景） ==")
        spawn("backend-a", ROOT / "backend",
              {"NODE_NAME": "A", "BACKEND_DB": str(work / "a.db")}, ports["A"])
        spawn("backend-b", ROOT / "backend",
              {"NODE_NAME": "B", "BACKEND_DB": str(work / "b.db")}, ports["B"])
        ok_a = wait_ready(f"http://127.0.0.1:{ports['A']}/healthz")
        ok_b = wait_ready(f"http://127.0.0.1:{ports['B']}/healthz")
        check(ok_a and ok_b, "两个后端启动并健康", f"A={ok_a} B={ok_b}")

        start_proxy()
        check(wait_ready(proxy + "/"), "代理启动并提供控制台页面")

        _, st = http("GET", f"{proxy}/api/status")
        check(st["active"] == "A", "初始现役节点为 A", f"active={st['active']}")

        print("\n== 场景 1：普通写入只落现役节点 A ==")
        code, w0 = http("POST", f"{proxy}/api/writes?delay=0", {"payload": "base-write"})
        check(code == 201 and w0["status"] == "ACKED", "普通写入成功回执",
              f"id={w0.get('id','')[:8]} node={w0.get('node')}")
        _, rec_a = http("GET", f"{proxy}/api/nodes/A/records")
        _, rec_b = http("GET", f"{proxy}/api/nodes/B/records")
        check(any(r["id"] == w0["id"] for r in rec_a["records"]), "写入存在于 A 的 SQLite")
        check(not any(r["id"] == w0["id"] for r in rec_b["records"]), "B 上没有该写入（未重复投递）")

        print("\n== 场景 2：慢回执在途切流 A -> B，不中断、不重复 ==")
        slow1 = SlowPost(proxy, 1.2, "slow-during-cutover-1")
        slow1.start()
        # 等代理把 PENDING 行落库（请求已送达 A、回执未归）
        deadline = time.time() + 5
        pending_id = None
        while time.time() < deadline:
            _, s = http("GET", f"{proxy}/api/status")
            for row in s["writes"]:
                if row["status"] == "PENDING":
                    pending_id = row["id"]
                    inflight = s["drainage"]["A"]["inflight_now"]
                    check(inflight >= 1, "切流前 A 显示在途写入", f"inflight_now={inflight}")
                    break
            if pending_id:
                break
            time.sleep(0.1)
        check(bool(pending_id), "慢写入已进入 PENDING（已送达、待回执）")

        code, sw = http("POST", f"{proxy}/api/switch", {"target": "B"})
        check(code == 200 and sw["ok"] and sw["active"] == "B", "在途切流 A -> B 成功")
        _, s2 = http("GET", f"{proxy}/api/status")
        check(s2["drainage"]["A"]["draining"] is True, "旧节点 A 进入排空调（DRAINING）")

        slow1.join(timeout=10)
        check(not slow1.is_alive() and slow1.result and slow1.result[0] == 201,
              "在途写入未被切流打断，仍正常拿到回执")
        check(slow1.write_id == pending_id and slow1.result[1]["node"] == "A",
              "回执仍来自原送达节点 A", f"node={slow1.result[1].get('node') if slow1.result else '?'}")
        row = wait_status(proxy, pending_id, "ACKED")
        check(row["target_node"] == "A", "代理记录中该写入始终绑定 A")

        code, w_new = http("POST", f"{proxy}/api/writes?delay=0", {"payload": "after-switch"})
        check(code == 201 and w_new["node"] == "B", "切流后新请求立即走新节点 B",
              f"node={w_new.get('node')}")
        _, rec_a = http("GET", f"{proxy}/api/nodes/A/records")
        _, rec_b = http("GET", f"{proxy}/api/nodes/B/records")
        ids_a, ids_b = {r["id"] for r in rec_a["records"]}, {r["id"] for r in rec_b["records"]}
        check(pending_id in ids_a and pending_id not in ids_b, "慢写入只在 A，未被投到 B")
        check(w_new["id"] in ids_b and w_new["id"] not in ids_a, "新写入只在 B")

        print("\n== 场景 3：目标节点探测失败 -> 保持旧路由 ==")
        http("POST", f"{proxy}/api/nodes/A/fault", {"on": True})
        code, blocked = http("POST", f"{proxy}/api/switch", {"target": "A"})
        check(code == 409 and blocked.get("blocked") and blocked.get("active") == "B",
              "A 故障时切向 A 被 409 拦截，现役仍为 B", blocked.get("reason", "")[:90])
        http("POST", f"{proxy}/api/nodes/A/fault", {"on": False})
        code, sw2 = http("POST", f"{proxy}/api/switch", {"target": "A"})
        check(code == 200 and sw2["active"] == "A", "故障解除后切流成功，现役回到 A")

        print("\n== 场景 4：连续再次切流，各自在途写入都绑定原节点 ==")
        t1 = SlowPost(proxy, 1.2, "roundtrip-a")
        t1.start()
        time.sleep(0.35)
        code, _ = http("POST", f"{proxy}/api/switch", {"target": "B"})
        check(code == 200, "第二次切流 A -> B 成功且不打断在途写入")
        t1.join(timeout=10)
        check(t1.result and t1.result[1]["node"] == "A", "切走前送达 A 的写入仍由 A 回执")

        t2 = SlowPost(proxy, 1.2, "roundtrip-b")
        t2.start()
        time.sleep(0.35)
        code, _ = http("POST", f"{proxy}/api/switch", {"target": "A"})
        check(code == 200, "第三次切流 B -> A 成功")
        t2.join(timeout=10)
        check(t2.result and t2.result[1]["node"] == "B",
              "切走前送达 B 的写入仍由 B 回执（再次切流不打断它）")

        print("\n== 场景 5：回执超时 -> 结果不确定，不补投，可事后向原节点核实 ==")
        active_before = http("GET", f"{proxy}/api/status")[1]["active"]
        t0 = time.time()
        code, tout = http("POST", f"{proxy}/api/writes?delay=5",
                          {"payload": "timeout-case"}, timeout=15)
        elapsed = time.time() - t0
        check(code == 504 and tout.get("uncertain") and
              tout["status"] == "TIMEOUT_UNCERTAIN",
              f"读超时返回 504 + TIMEOUT_UNCERTAIN（{elapsed:.1f}s 触发）")
        timeout_id = tout["id"]
        timeout_node = tout["node"]
        _, s3 = http("GET", f"{proxy}/api/status")
        row = next(w for w in s3["writes"] if w["id"] == timeout_id)
        check(row["status"] == "TIMEOUT_UNCERTAIN", "超时状态已落库，页面可见结果不确定")
        _, rec_other = http("GET", f"{proxy}/api/nodes/"
                            f"{'B' if timeout_node == 'A' else 'A'}/records")
        check(not any(r["id"] == timeout_id for r in rec_other["records"]),
              "超时后代理没有向另一节点补投")

        print("   等待后端慢回执结束后，向原送达节点查询核实……")
        time.sleep(4.2)
        code, ref = http("GET", f"{proxy}/api/writes/{timeout_id}/refresh")
        check(code == 200 and ref["write"]["status"] == "ACKED"
              and ref["write"]["target_node"] == timeout_node,
              "向原节点查询后确认：写入其实已落库并回执，状态就地更正，未换节点")

        print("\n== 场景 6：全量核对，两侧后端写入不相交、每条恰好一次 ==")
        _, rec_a = http("GET", f"{proxy}/api/nodes/A/records")
        _, rec_b = http("GET", f"{proxy}/api/nodes/B/records")
        ids_a, ids_b = {r["id"] for r in rec_a["records"]}, {r["id"] for r in rec_b["records"]}
        check(ids_a.isdisjoint(ids_b), "A/B 后端写入 ID 集合不相交（无任何重复投递）")
        _, s_all = http("GET", f"{proxy}/api/status")
        proxy_ids = {w["id"] for w in s_all["writes"]}
        check(proxy_ids == ids_a | ids_b,
              f"代理侧 {len(proxy_ids)} 条写入与后端记录一一对应",
              f"A={len(ids_a)} B={len(ids_b)}")

        # 直接打开后端 SQLite 核对持久化（后端各自保存写入的硬性要求）
        for node, db_path in (("A", work / "a.db"), ("B", work / "b.db")):
            con = sqlite3.connect(db_path)
            n = con.execute("SELECT COUNT(*) FROM writes").fetchone()[0]
            con.close()
            check(n == len(ids_a if node == "A" else ids_b),
                  f"后端 {node} 的 SQLite 持久化写入数 = {n}")

        print("\n== 场景 7：业务流键——同键严格串行，不同键互不阻塞 ==")
        _, st = http("GET", f"{proxy}/api/status")
        check(st["active"] == "A", "场景 7 起点现役节点为 A", f"active={st['active']}")
        code, q1 = http("POST", f"{proxy}/api/writes?delay=1.5",
                        {"payload": "s1-1", "stream_key": "s1"})
        check(code == 202 and q1["status"] == "QUEUED" and q1["queued"],
              "带键写入受理即 202 排队返回", f"seq={q1.get('stream_seq')}")
        code, q2 = http("POST", f"{proxy}/api/writes?delay=0",
                        {"payload": "s1-2", "stream_key": "s1"})
        code, q3 = http("POST", f"{proxy}/api/writes?delay=0",
                        {"payload": "s1-3", "stream_key": "s1"})
        check(q2["stream_seq"] == q1["stream_seq"] + 1
              and q3["stream_seq"] == q2["stream_seq"] + 1,
              "同键三笔受理序号连续递增",
              f"{q1['stream_seq']},{q2['stream_seq']},{q3['stream_seq']}")

        time.sleep(0.4)  # 第一笔慢回执仍在途
        check(q2["id"] not in backend_ids(work, "A")
              and q2["id"] not in backend_ids(work, "B"),
              "前一笔未回执，第二笔未投递到任何后端")
        _, s = http("GET", f"{proxy}/api/status")
        w2 = next(w for w in s["writes"] if w["id"] == q2["id"])
        check(w2["status"] == "QUEUED" and w2.get("blocked_by") == q1["id"],
              "第二笔保持排队且页面显示被第一笔阻塞",
              f"status={w2['status']} blocked_by={str(w2.get('blocked_by'))[:8]}")

        # 不同键的写入不被 s1 的慢回执阻塞
        code, k2 = http("POST", f"{proxy}/api/writes?delay=0",
                        {"payload": "k2-1", "stream_key": "k2"})
        check(code == 202, "另一键写入同样立即受理")
        row = wait_status(proxy, k2["id"], "ACKED", timeout=5)
        _, s = http("GET", f"{proxy}/api/status")
        w_q2 = next(w for w in s["writes"] if w["id"] == q2["id"])
        check(w_q2["status"] == "QUEUED",
              "不同键互不阻塞：k2 已回执时 s1 第二笔仍在排队",
              f"q2={w_q2['status']}")
        check(k2["id"] in backend_ids(work, "A")
              and q2["id"] not in backend_ids(work, "A"),
              "k2 已投递落库，s1 第二笔仍未投递")

        wait_status(proxy, q1["id"], "ACKED")
        wait_status(proxy, q2["id"], "ACKED")
        wait_status(proxy, q3["id"], "ACKED")
        order_a = backend_ids(work, "A")
        idx = [order_a.index(x) for x in (q1["id"], q2["id"], q3["id"])]
        check(idx == sorted(idx), "同键三笔按受理顺序投递到后端",
              f"rowid 顺序索引={idx}")

        print("\n== 场景 8：排队期间切流，待投递写入采用出队时的现役节点 ==")
        code, p1 = http("POST", f"{proxy}/api/writes?delay=1.5",
                        {"payload": "s2-1", "stream_key": "s2"})
        code, p2 = http("POST", f"{proxy}/api/writes?delay=0",
                        {"payload": "s2-2", "stream_key": "s2"})
        time.sleep(0.3)  # 第一笔在途（绑定 A），第二笔排队
        code, sw = http("POST", f"{proxy}/api/switch", {"target": "B"})
        check(code == 200 and sw["active"] == "B", "排队期间切流 A -> B 成功")
        row1 = wait_status(proxy, p1["id"], "ACKED")
        check(row1["target_node"] == "A", "在途首笔仍由 A 回执")
        row2 = wait_status(proxy, p2["id"], "ACKED")
        check(row2["target_node"] == "B",
              "第二笔出队时采用当时现役节点 B", f"node={row2['target_node']}")
        check(p2["id"] in backend_ids(work, "B")
              and p2["id"] not in backend_ids(work, "A"),
              "第二笔只落在 B，未投到 A")

        print("\n== 场景 9：前一笔回执超时 -> 后续阻塞并显示阻塞 ID，核实后自动接续 ==")
        code, u1 = http("POST", f"{proxy}/api/writes?delay=4",
                        {"payload": "s3-1", "stream_key": "s3"})
        code, u2 = http("POST", f"{proxy}/api/writes?delay=0",
                        {"payload": "s3-2", "stream_key": "s3"})
        wait_status(proxy, u1["id"], "TIMEOUT_UNCERTAIN", timeout=8)
        time.sleep(0.3)
        _, s = http("GET", f"{proxy}/api/status")
        w2 = next(w for w in s["writes"] if w["id"] == u2["id"])
        check(w2["status"] == "QUEUED" and w2.get("blocked_by") == u1["id"],
              "前一笔超时后第二笔保留排队并显示阻塞写入 ID")
        check(s["streams"]["s3"]["blocked_head"] == u1["id"],
              "队列视图显示该键被首笔（超时写入）阻塞")
        check(u2["id"] not in backend_ids(work, "A")
              and u2["id"] not in backend_ids(work, "B"),
              "阻塞期间第二笔未投递到任何后端")
        check(u1["id"] in backend_ids(work, "B"),
              "超时首笔已送达 B（不得重投）")

        print("   等待后端慢回执完成后核实……")
        deadline = time.time() + 10
        while time.time() < deadline:
            _, ref = http("GET", f"{proxy}/api/writes/{u1['id']}/refresh")
            if ref["write"]["status"] == "ACKED":
                break
            time.sleep(0.4)
        check(ref["write"]["status"] == "ACKED", "向原节点核实：超时首笔确认已回执")
        row = wait_status(proxy, u2["id"], "ACKED", timeout=8)
        check(row["target_node"] == "B", "核实成功后第二笔自动接续投递并回执")

        print("\n== 场景 10：代理重启——队列接续，可能已送达的写入不重投 ==")
        code, r1 = http("POST", f"{proxy}/api/writes?delay=3",
                        {"payload": "s4-1", "stream_key": "s4"})
        code, r2 = http("POST", f"{proxy}/api/writes?delay=0",
                        {"payload": "s4-2", "stream_key": "s4"})
        time.sleep(0.5)  # 首笔在途（已送达 B，回执未归）
        restart_proxy(hard=True)
        check(wait_ready(proxy + "/"), "代理崩溃（SIGKILL）后用同一 SQLite 重启恢复")

        row1 = wait_status(proxy, r1["id"], "TIMEOUT_UNCERTAIN")
        check("restart" in row1["status_detail"] or "ack lost" in row1["status_detail"],
              "重启时在途的带键写入转 TIMEOUT_UNCERTAIN（回执丢失，不重投）")
        _, s = http("GET", f"{proxy}/api/status")
        w2 = next(w for w in s["writes"] if w["id"] == r2["id"])
        check(w2["status"] == "QUEUED" and w2.get("blocked_by") == r1["id"],
              "重启后第二笔仍排队并被首笔阻塞")
        check(backend_ids(work, "B").count(r1["id"]) == 1,
              "已送达 B 的首笔未被重投（B 上仍只有一条）")
        check(r2["id"] not in backend_ids(work, "B"),
              "重启后阻塞中的第二笔未被提前投递")

        print("   等后端慢回执完成后核实首笔，队列应自动接续……")
        deadline = time.time() + 12
        while time.time() < deadline:
            _, ref = http("GET", f"{proxy}/api/writes/{r1['id']}/refresh")
            if ref["write"]["status"] == "ACKED":
                break
            time.sleep(0.4)
        check(ref["write"]["status"] == "ACKED", "重启后向原节点核实：首笔确认已回执")
        row = wait_status(proxy, r2["id"], "ACKED", timeout=8)
        check(row["target_node"] == "B", "核实后阻塞队列自动接续，第二笔投递回执")
        check(backend_ids(work, "B").count(r1["id"]) == 1,
              "全程首笔只在 B 出现一次（重启+核实均未重投）")

        print("\n== 场景 11：前一笔确知未受理（FAILED）-> 后续立即接续 ==")
        http("POST", f"{proxy}/api/nodes/B/fault", {"on": True})
        code, f1 = http("POST", f"{proxy}/api/writes?delay=0",
                        {"payload": "s5-1", "stream_key": "s5"})
        code, f2 = http("POST", f"{proxy}/api/writes?delay=0",
                        {"payload": "s5-2", "stream_key": "s5"})
        wait_status(proxy, f1["id"], "FAILED", timeout=8)
        row = wait_status(proxy, f2["id"], "FAILED", timeout=8)
        check(True, "现役节点故障拒绝时，同键两笔均被确知未受理（FAILED）并连续放行")
        check(f1["id"] not in backend_ids(work, "B")
              and f2["id"] not in backend_ids(work, "B"),
              "FAILED 写入未在任何后端落库（确知未受理）")
        http("POST", f"{proxy}/api/nodes/B/fault", {"on": False})
        code, f3 = http("POST", f"{proxy}/api/writes?delay=0",
                        {"payload": "s5-3", "stream_key": "s5"})
        row = wait_status(proxy, f3["id"], "ACKED", timeout=8)
        check(row["target_node"] == "B",
              "故障解除后同键第三笔正常投递回执（队列未被 FAILED 卡死）")

        print("\n== 场景 12：并发同键提交——序号唯一，投递顺序 == 受理顺序 ==")
        threads = [KeyedPost(proxy, 0, f"conc-{i}", "s6") for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15)
        check(all(t.result and t.result[0] == 202 for t in threads),
              "并发 6 笔同键写入全部受理排队")
        conc_ids = [t.result[1]["id"] for t in threads]
        con = sqlite3.connect(work / "proxy.db")
        seq_rows = con.execute(
            "SELECT id, stream_seq FROM writes WHERE stream_key = 's6' "
            "ORDER BY stream_seq").fetchall()
        con.close()
        check(len(seq_rows) == 6 and len({r[1] for r in seq_rows}) == 6,
              "并发下同键受理序号唯一无错乱", f"seqs={sorted(r[1] for r in seq_rows)}")
        seq_order = [r[0] for r in seq_rows]
        for wid in seq_order:
            wait_status(proxy, wid, "ACKED", timeout=15)
        order_b = [x for x in backend_ids(work, "B") if x in set(seq_order)]
        check(order_b == seq_order,
              "并发同键写入投递顺序与受理顺序一致（串行无乱序）")

        print("\n== 场景 13：终态全量核对 ==")
        _, s_all = http("GET", f"{proxy}/api/status")
        non_terminal = [w for w in s_all["writes"]
                        if w["status"] not in ("ACKED", "FAILED")]
        check(not non_terminal, "全部写入到达终态（无残留排队/在途）",
              f"剩余={len(non_terminal)}")
        keyed = [w for w in s_all["writes"] if w.get("stream_key")]
        keyed_failed = [w for w in keyed if w["status"] == "FAILED"]
        check(all(w["status"] == "ACKED" for w in keyed
                  if w["stream_key"] != "s5")
              and len(keyed_failed) == 2
              and all(w["stream_key"] == "s5" for w in keyed_failed),
              f"全部 {len(keyed)} 笔带键写入终态正确"
              f"（仅故障注入的 2 笔 FAILED，其余全 ACKED）")
        check(not s_all["streams"], "所有业务流队列已排空",
              f"残留={list(s_all['streams'])}")
        ids_a, ids_b = set(backend_ids(work, "A")), set(backend_ids(work, "B"))
        check(ids_a.isdisjoint(ids_b), "A/B 后端写入 ID 集合仍不相交（无重复投递）")
        failed_ids = {w["id"] for w in s_all["writes"] if w["status"] == "FAILED"}
        check(not (failed_ids & (ids_a | ids_b)),
              "FAILED（确知未受理）写入未出现在任何后端")
        delivered = {w["id"] for w in s_all["writes"]
                     if w["target_node"] and w["status"] != "FAILED"}
        check(delivered == ids_a | ids_b,
              "代理侧已投递写入与两后端记录一一对应",
              f"proxy={len(delivered)} A={len(ids_a)} B={len(ids_b)}")

    finally:
        print("\n== 清理进程 ==")
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()
        if FAIL:
            print(f"\n日志保留在: {logs}")
        else:
            shutil.rmtree(work, ignore_errors=True)

    print(f"\n================ 自测结果: {PASS} 通过 / {FAIL} 失败 ================")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
