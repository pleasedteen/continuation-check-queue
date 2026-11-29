#!/usr/bin/env python3
"""发布前检查队列：校验用集成测试（仅标准库，无需 pytest）。

一条命令：  python3 tests/test_queue.py        （通常 < 15 秒）
或用 run_all  :  python3 tests/run_tests.py    （带计时与摘要）

覆盖：
  1. 主检查多轮暂停 / 续跑，单工作进程、每次只跑一项也能跑完
  2. 共享名额上限：从放行到结果接纳前都占名额；上限=1 时大批次与小批次轮转
  3. 租约续期；过期后重新领取；旧进程迟到结果被拒绝、流程不变
  4. 强制停止后用原 SQLite 数据重启，已接纳子结果保留，流程继续
  5. 每一批结果只推进主检查一次；暂停/状态/整批一起生效
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from release_queue import (  # noqa: E402
    CheckOutcome,
    ConflictError,
    PauseCommand,
    Queue,
    Worker,
    chain_check,
    fanout_check,
    run_child_check,
    run_main_check,
    simulate_child,
)
from release_queue.api import ApiServer  # noqa: E402

PASSED = []
FAILED = []


class Clock:
    """可手动推进的时钟，便于在不 sleep 的情况下测试租约过期。"""

    def __init__(self):
        self.t = time.time()

    def __call__(self):
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def check(name):
    def deco(fn):
        def wrapper(*a, **kw):
            start = time.monotonic()
            try:
                fn(*a, **kw)
            except Exception:
                FAILED.append(name)
                print(f"  FAIL  {name}  ({time.monotonic()-start:.2f}s)")
                traceback.print_exc()
            else:
                PASSED.append(name)
                print(f"  ok    {name}  ({time.monotonic()-start:.2f}s)")

        wrapper.__name__ = fn.__name__
        return wrapper

    return deco


def tmpdb() -> str:
    fd, path = tempfile.mkstemp(suffix=".sqlite3")
    os.close(fd)
    os.unlink(path)
    return path


def assert_eq(actual, expected, msg=""):
    assert actual == expected, f"{msg}: expected {expected!r}, got {actual!r}"


def assert_true(cond, msg=""):
    assert cond, msg


def child_states(status: dict) -> dict:
    return {c["name"]: c["status"] for c in status["children"]}


def run_worker_until_idle(queue, owner, max_ticks=5000, verbose=False):
    w = Worker(queue, owner=owner, poll_interval=0.002, verbose=verbose)
    for _ in range(max_ticks):
        if not w.tick():
            return w
    raise AssertionError("worker did not become idle")


# --------------------------------------------------------------------- 1. 多轮暂停
@check("multi-round pause/resume on a single worker, one item at a time")
def test_multi_round_single_worker():
    db = tmpdb()
    q = Queue(db, lease_seconds=10, max_inflight_children=1)
    try:
        # 自定义检查：每轮只交 2 个子检查，共 6 个，需要 3 轮暂停
        def staged(ctx):
            state = ctx.get("state") or {"done": []}
            done = list(state["done"])
            for item in ctx.get("last_batch_results") or []:
                done.append(item["name"])
            round_no = len(done) // 2
            if len(done) >= 6:
                return CheckOutcome.done({"all": sorted(done), "rounds": round_no})
            base = len(done)
            return CheckOutcome.pause(
                [{"name": f"x{i}", "payload": {"n": i}} for i in range(base, base + 2)],
                state={"done": done},
                run_check=True,
            )

        rid = q.submit_run("staged", {"k": "v"})
        w = Worker(q, owner="solo", poll_interval=0.002, verbose=False,
                   checks={"staged": staged}, idle_exit_after=0)
        # 每次只允许做一项：反复启动同一个 worker，每次 tasks_done+1
        assert_true(w.role == "both")
        for _ in range(200):
            w.max_tasks = w.tasks_done + 1
            w.run()
            st = q.run_status(rid)
            if st["status"] == "done":
                break
        else:
            raise AssertionError("run did not finish with one-at-a-time worker")

        st = q.run_status(rid)
        assert_eq(st["status"], "done")
        assert_eq(st["result"]["all"], [f"x{i}" for i in range(6)])
        assert_eq(st["result"]["rounds"], 3, "three pause rounds")
        assert_eq(len(st["batches"]), 3)
        for batch in st["batches"]:
            assert_eq(batch["completed"], batch["total"])
        assert_eq(st["inflight_children"], 0)
    finally:
        q.close()
        for suffix in ("", "-wal", "-shm"):
            try:
                os.unlink(db + suffix)
            except FileNotFoundError:
                pass


# ------------------------------------------------------------------- 2. 共享上限
@check("shared slot cap: waiting children hold no slot; batches rotate at cap=1")
def test_shared_cap_round_robin():
    db = tmpdb()
    q = Queue(db, lease_seconds=30, max_inflight_children=1)
    try:
        big = q.submit_run("fanout", {"fan": 6})
        small = q.submit_run("fanout", {"fan": 2})
        c = q.claim_run("main")
        q.pause_run(big, "main", c.lease.token,
                    PauseCommand(children=[f"b{i}" for i in range(6)], run_check=True))
        c = q.claim_run("main")
        q.pause_run(small, "main", c.lease.token,
                    PauseCommand(children=[f"s{i}" for i in range(2)], run_check=True))

        st_big = q.run_status(big)
        st_small = q.run_status(small)
        # 上限 1：只有一项被放行，其余 waiting；名额被占时小批次尚未放行
        assert_eq(sum(1 for x in st_big["children"] if x["status"] in ("admitted", "claimed")), 1)
        assert_eq(sum(1 for x in st_small["children"] if x["waiting_for_slot"]), 2)
        assert_eq(st_big["inflight_children"], 1)

        order = []
        for _ in range(20):
            ch = q.claim_child("child")
            if ch is None:
                break
            order.append(ch.name)
            # 接纳前，名额始终被占用（此处正是“执行中”阶段）
            q.submit_child_result(ch.child_id, "child", ch.lease.token,
                                  result={"name": ch.name})
        assert_eq(len(order), 8, "all children executed")
        # 小批次必须在大批次处理完之前拿到名额
        assert_true("s0" in order[:4], f"small batch starved: {order}")
        assert_true(order.index("s0") < order.index("b5"), f"order={order}")
        # 轮转交错，而不是先做完 6 个大项
        assert_eq(order, ["b0", "s0", "b1", "s1", "b2", "b3", "b4", "b5"], "fair rotation")

        # 提交方能看出哪些已放行、哪些在等名额
        st = q.run_status(small)
        assert_true(all(x["admitted"] for x in st["children"]))
        assert_eq(st["inflight_children"], 0)
    finally:
        q.close()
        _cleanup(db)


@check("slot cap counts claimed and expired-but-unclaimed children")
def test_cap_includes_expired_claims():
    clk = Clock()
    db = tmpdb()
    q = Queue(db, lease_seconds=5, max_inflight_children=1, clock=clk)
    try:
        rid = q.submit_run("fanout", {"fan": 3})
        c = q.claim_run("m")
        q.pause_run(rid, "m", c.lease.token,
                    PauseCommand(children=[f"c{i}" for i in range(3)], run_check=True))
        ch = q.claim_child("w1")
        assert_eq(ch.name, "c0")
        # 租约过期：仍算占名额，不能被跳过去放行 c2，也不能重复领取
        clk.advance(6)
        st = q.run_status(rid)
        assert_eq(st["inflight_children"], 1, "expired claim still holds a slot")
        assert_eq(child_states(st)["c1"], "waiting")
        # 另一个进程接手同一项
        ch2 = q.claim_child("w2")
        assert_eq(ch2.child_id, ch.child_id)
        assert_true(ch2.lease.token != ch.lease.token)
        # 旧进程迟到：拒绝，且状态不变
        try:
            q.submit_child_result(ch.child_id, "w1", ch.lease.token, result="late")
        except ConflictError as exc:
            assert_eq(exc.reason, "stale_lease")
        else:
            raise AssertionError("stale child result must be rejected")
        st = q.run_status(rid)
        assert_eq(child_states(st)["c0"], "claimed")
        assert_eq(st["inflight_children"], 1)
        q.submit_child_result(ch2.child_id, "w2", ch2.lease.token, result="fresh")
        st = q.run_status(rid)
        assert_eq(child_states(st)["c0"], "accepted")
        assert_eq(child_states(st)["c1"], "admitted")
        assert_eq(st["inflight_children"], 1)
    finally:
        q.close()
        _cleanup(db)


# --------------------------------------------------------------- 3. 租约与接管
@check("lease renewal extends hold; expired main lease is taken over; late report rejected")
def test_lease_takeover():
    clk = Clock()
    db = tmpdb()
    q = Queue(db, lease_seconds=5, max_inflight_children=2, clock=clk)
    try:
        rid = q.submit_run("slow", {"seconds": 0})
        a = q.claim_run("worker-A")
        assert_true(a is not None)
        # 续租：在期限内可续，原来的 token 继续有效
        clk.advance(3)
        q.renew_run_lease(rid, "worker-A", a.lease.token)
        clk.advance(3)  # 距领取 6s，但距续租 3s
        assert_true(q.claim_run("worker-B") is None, "renewed lease must still hold")
        # 别的 worker 不能续别人的租约
        try:
            q.renew_run_lease(rid, "worker-B", a.lease.token)
        except ConflictError:
            pass
        else:
            raise AssertionError("foreign owner must not renew")
        # 过期后 B 接手
        clk.advance(3)
        b = q.claim_run("worker-B")
        assert_true(b is not None, "expired run should be re-claimable")
        assert_eq(b.run_id, rid)
        assert_true(b.lease.token > a.lease.token)
        # A 的迟到报告不能改变流程
        try:
            q.complete_run(rid, "worker-A", a.lease.token, result={"from": "A"})
        except ConflictError as exc:
            assert_eq(exc.reason, "stale_lease")
        else:
            raise AssertionError("late main result must be rejected")
        assert_eq(q.run_status(rid)["status"], "running")
        # B 正常完成
        q.complete_run(rid, "worker-B", b.lease.token, result={"from": "B"})
        st = q.run_status(rid)
        assert_eq(st["status"], "done")
        assert_eq(st["result"], {"from": "B"})
    finally:
        q.close()
        _cleanup(db)


@check("main lease expiring mid-batch: resume continues after batch completes")
def test_main_lease_expiry_mid_batch():
    clk = Clock()
    db = tmpdb()
    q = Queue(db, lease_seconds=5, max_inflight_children=2, clock=clk)
    try:
        rid = q.submit_run("fanout", {"fan": 3})
        a = q.claim_run("A")
        q.pause_run(rid, "A", a.lease.token,
                    PauseCommand(children=["c0", "c1", "c2"], state={"step": 1},
                                 run_check=True))
        # 主检查已暂停，执行位空闲；子检查领一个后“失联”
        ch = q.claim_child("child-A")
        clk.advance(6)
        # 另一进程接手子检查并完成整批
        ch2 = q.claim_child("child-B")
        assert_eq(ch2.child_id, ch.child_id)
        q.submit_child_result(ch2.child_id, "child-B", ch2.lease.token, result=1)
        for _ in range(2):
            c2 = q.claim_child("child-B")
            q.submit_child_result(c2.child_id, "child-B", c2.lease.token, result=2)
        st = q.run_status(rid)
        # 整批齐全 -> 主检查被挂回队列一次
        assert_eq(st["status"], "admitted")
        assert_eq([c["status"] for c in st["children"]], ["done", "done", "done"])
        resume = q.claim_run("B")
        assert_true(resume is not None)
        assert_eq(resume.context["state"], {"step": 1})
        assert_eq(len(resume.context["last_batch_results"]), 3)
    finally:
        q.close()
        _cleanup(db)


# --------------------------------------------------------------- 4. 强制重启
@check("forced stop + restart from same SQLite: accepted results survive, flow continues")
def test_force_restart():
    db = tmpdb()
    q = Queue(db, lease_seconds=1, max_inflight_children=2)
    rid = q.submit_run("fanout", {"fan": 5, "batch_size": 5})
    c = q.claim_run("main")
    q.pause_run(rid, "main", c.lease.token,
                PauseCommand(children=[f"d{i}" for i in range(5)], state={"k": 42},
                             run_check=True))
    # 执行其中 3 项并接纳，第 4 项领取后进程被“强杀”
    for _ in range(3):
        ch = q.claim_child("child")
        q.submit_child_result(ch.child_id, "child", ch.lease.token, result=ch.name)
    pending = q.claim_child("child")
    assert_true(pending is not None)
    q.stop()  # 模拟调度器被强制停止，未提交的工作直接丢失
    try:
        q.claim_child("child")
    except Exception:
        pass
    q.close()

    # 用同一 db 重启（更短的租约，便于接管遗留 claimed）
    q2 = Queue(db, lease_seconds=0.2, max_inflight_children=2)
    try:
        st = q2.run_status(rid)
        assert_eq(st["status"], "paused")
        accepted = [c for c in st["children"] if c["status"] == "accepted"]
        assert_eq(len(accepted), 3, "accepted children preserved across restart")
        assert_eq([c["result"] for c in accepted], ["d0", "d1", "d2"])
        # 暂停时交回的续跑状态与整批子检查一起持久化
        assert_eq(st["state"], {"k": 42})
        assert_true(st["has_saved_state"])

        time.sleep(1.1)  # 原始租约 1s：遗留的 claimed 已过期
        reaped = q2.reap_expired()
        assert_true(reaped["children_reclaimed"] >= 1, reaped)
        assert_eq(q2.run_status(rid)["inflight_children"], 2)

        w = Worker(q2, owner="restart-worker", poll_interval=0.002, verbose=False,
                   idle_exit_after=0)
        w.run()

        st = q2.run_status(rid)
        assert_eq(st["status"], "done")
        assert_eq(st["result"]["completed"], [f"d{i}" for i in range(5)])
        assert_eq(st["inflight_children"], 0)
        # 续跑时确实带回了原状态和整批结果（fanout 把它们记进结果）
        assert_eq(st["result"]["batches"], 0)  # 状态里没有 batches 字段
        assert_true(st["has_saved_state"])
        # 数据库层面确认只有一批、每个子结果一条
        con = sqlite3.connect(db)
        try:
            n = con.execute(
                "SELECT COUNT(*) FROM children WHERE run_id=? AND status='done'", (rid,)
            ).fetchone()[0]
            assert_eq(n, 5)
            job_rows = con.execute(
                "SELECT status FROM jobs WHERE run_id=?", (rid,)
            ).fetchall()
            assert_true(all(r[0] == "done" for r in job_rows), job_rows)
        finally:
            con.close()
    finally:
        q2.close()
        _cleanup(db)


# ------------------------------------------------- 5. 每批只推进一次 / 原子性
@check("each batch advances the main check exactly once; state+children atomic")
def test_single_advance_per_batch():
    clk = Clock()
    db = tmpdb()
    q = Queue(db, lease_seconds=5, max_inflight_children=4, clock=clk)
    try:
        rid = q.submit_run("fanout", {"fan": 2})
        a = q.claim_run("main")
        q.pause_run(rid, "main", a.lease.token,
                    PauseCommand(children=["p0", "p1"], state={"v": 1},
                                 run_check=True))
        # 在批未完成时，主检查不可领取；重复结果被拒绝
        assert_true(q.claim_run("main2") is None)
        c1 = q.claim_child("w")
        q.submit_child_result(c1.child_id, "w", c1.lease.token, result=1)
        try:
            q.submit_child_result(c1.child_id, "w", c1.lease.token, result=1)
        except ConflictError:
            pass
        else:
            raise AssertionError("duplicate child result must be rejected")
        assert_true(q.claim_run("main2") is None, "batch not yet complete")
        c2 = q.claim_child("w")
        ack = q.submit_child_result(c2.child_id, "w", c2.lease.token, result=2)
        assert_true(ack["batch_complete"] and ack["main_run_requeued"])
        st = q.run_status(rid)
        assert_eq(st["status"], "admitted")
        # 恰好一个可领取的执行位（每批只推进一次）
        first = q.claim_run("main2")
        assert_true(first is not None and first.context["state"] == {"v": 1})
        assert_true(q.claim_run("main3") is None, "only one execution slot per batch")

        # 再次暂停，验证第二批也是原子整体（上限 4，立刻放行）
        q.pause_run(rid, "main2", first.lease.token,
                    PauseCommand(children=["q0"], state={"v": 2}, run_check=False))
        st = q.run_status(rid)
        assert_eq(st["status"], "paused")
        assert_eq(child_states(st)["q0"], "admitted")
        # run_check=False：完成后不自动续跑，需手动 resume
        c3 = q.claim_child("w")
        ack = q.submit_child_result(c3.child_id, "w", c3.lease.token, result=3)
        assert_true(ack["batch_complete"])
        assert_true(not ack["main_run_requeued"])
        assert_true(q.claim_run("main3") is None)
        q.resume_run(rid)
        resumed = q.claim_run("main3")
        assert_true(resumed is not None)
        assert_eq(resumed.context["state"], {"v": 2})
    finally:
        q.close()
        _cleanup(db)


# ------------------------------------------------------------------ HTTP 接口
@check("HTTP API: submit, progress exposes admitted vs waiting, result")
def test_http_api():
    db = tmpdb()
    q = Queue(db, lease_seconds=10, max_inflight_children=1)
    srv = ApiServer(q, port=0).start()
    import urllib.request

    def call(method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            srv.base_url + path, data=data, method=method,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read())

    try:
        code, out = call("POST", "/runs",
                         {"check_name": "fanout", "params": {"fan": 4, "batch_size": 2}})
        assert_eq(code, 202)
        rid = out["run_id"]
        code, pending = call("GET", f"/runs/{rid}")
        assert_eq(pending["status"], "pending")
        # fanout 在这里由 worker 跑掉，验证提交时 202 的契约即可；下面用 slow
        # 继续验证进度/结果视图。

        # 用 API 允许的检查跑完，验证进度视图会区分已放行 / 等名额
        code, out = call("POST", "/runs",
                         {"check_name": "slow", "params": {"seconds": 0}})
        rid2 = out["run_id"]
        w = Worker(q, owner="http-worker", poll_interval=0.002, verbose=False,
                   idle_exit_after=0)
        w.run()
        code, st = call("GET", f"/runs/{rid2}")
        assert_eq(st["status"], "done")
        code, res = call("GET", f"/runs/{rid2}/result")
        assert_eq(code, 200)
        assert_eq(res["status"], "done")

        # 手动把一个 run 推进到暂停，检查 children 视图的两个集合
        code, out = call("POST", "/runs",
                         {"check_name": "slow", "params": {"seconds": 0}})
        rid3 = out["run_id"]
        c = q.claim_run("http-main")
        assert_eq(c.run_id, rid3)
        q.pause_run(rid3, "http-main", c.lease.token,
                    PauseCommand(children=["h0", "h1", "h2"],
                                 state={"x": 1}, run_check=False))
        code, view = call("GET", f"/runs/{rid3}/children")
        assert_eq(code, 200)
        assert_eq(view["max_inflight_children"], 1)
        assert_eq(view["inflight_children"], 1)
        assert_eq([x["waiting_for_slot"] for x in view["children"]],
                  [False, True, True])
        assert_eq([x["admitted"] for x in view["children"]],
                  [True, False, False])

        code, out = call("GET", "/stats")
        assert_eq(code, 200)
        assert_true("runs" in out and "children" in out)
        # 取消后不再占名额
        code, out = call("POST", f"/runs/{rid3}/cancel", {"reason": "test"})
        assert_eq(out["status"], "cancelled")
        code, st = call("GET", f"/runs/{rid3}")
        assert_eq(st["status"], "cancelled")
        assert_eq(st["inflight_children"], 0)
    finally:
        srv.stop()
        q.close()
        _cleanup(db)


# ------------------------------------------------------- 真实进程级强杀 + 重启
@check("real processes: sigkill worker, restart, queue finishes (no corrupted state)")
def test_process_sigkill():
    db = tmpdb()
    # 先建库并提交任务（父进程初始化 schema，避免并发建表）
    seed = Queue(db, lease_seconds=1, max_inflight_children=1)
    rid = seed.submit_run("fanout", {"fan": 4, "batch_size": 4})
    seed.close()

    env = dict(os.environ, PYTHONPATH=str(ROOT))
    proc = subprocess.Popen(
        [sys.executable, "-m", "release_queue", "worker", "--db", db,
         "--lease-seconds", "1", "--poll", "0.01", "--quiet"],
        env=env, cwd=str(ROOT),
    )
    # 等它至少暂停过一次（写入一批子检查）
    q = Queue(db, lease_seconds=1)
    deadline = time.time() + 10
    while time.time() < deadline:
        st = q.run_status(rid)
        if len(st["children"]) > 0:
            break
        time.sleep(0.02)
    q.close()
    proc.kill()
    proc.wait(timeout=5)

    assert_true(len(st["children"]) == 4, st["children"])
    # 重启：用同一 DB 再起一个 worker，应该能完成
    q2 = Queue(db, lease_seconds=1, max_inflight_children=1)
    try:
        time.sleep(1.1)  # 让任何遗留租约过期
        w = Worker(q2, owner="after-kill", poll_interval=0.002, verbose=False,
                   idle_exit_after=0)
        w.run()
        st = q2.run_status(rid)
        assert_eq(st["status"], "done")
        assert_eq(sorted(st["result"]["completed"]), [f"dep-{i:04d}" for i in range(4)])
    finally:
        q2.close()
        _cleanup(db)


def _cleanup(db: str) -> None:
    for suffix in ("", "-wal", "-shm"):
        try:
            os.unlink(db + suffix)
        except FileNotFoundError:
            pass


# ------------------------------------------------- 6. 多层子检查（单 worker / 上限 1）
@check("nested children: multi-round suspend/resume, one worker, cap=1")
def test_nested_multi_round_single_worker():
    db = tmpdb()
    q = Queue(db, lease_seconds=10, max_inflight_children=1)
    try:
        tex = []

        # 顶层：两轮，每轮 2 个子检查；每个子检查自己也两轮、每轮 2 个下级。
        def top(ctx):
            state = ctx.get("state") or {"rounds_done": 0}
            results = ctx.get("last_batch_results") or []
            rounds_done = state["rounds_done"] + (
                1 if ctx.get("last_batch_no") is not None else 0
            )
            if rounds_done >= 2:
                return CheckOutcome.done(
                    {"levels": rounds_done,
                     "children": [r["name"] for r in results]}
                )
            # 顶层子检查自己是一个两层 chain
            return CheckOutcome.pause(
                [
                    {"name": f"leaf-{rounds_done}-{w}",
                     "payload": {"check": "chain", "rounds": 2, "width": 2,
                                 "depth": 1}}
                    for w in range(2)
                ],
                state={"rounds_done": rounds_done},
                run_check=True,
            )

        rid = q.submit_run("top", {})
        w = Worker(q, owner="solo", poll_interval=0.002, verbose=False,
                   checks={"top": top}, idle_exit_after=0)
        # 每次只做一项任务，反复启动同一个 worker（单 worker、一次一项）
        for _ in range(400):
            w.max_tasks = w.tasks_done + 1
            w.run()
            if q.run_status(rid)["status"] == "done":
                break
        else:
            raise AssertionError("nested run did not finish one-at-a-time")

        st = q.run_status(rid)
        assert_eq(st["status"], "done")
        assert_eq(st["result"]["levels"], 2)
        assert_eq(st["inflight_children"], 0)
        # 顶层只看到它自己这一层的 4 个直属子检查，全部 done
        assert_eq(len(st["children"]), 4)
        assert_true(all(c["status"] == "done" for c in st["children"]),
                    [c["status"] for c in st["children"]])
        # 每个直属子检查自己也挂起过、有下级，并且最终只有一份结果
        for c in st["children"]:
            detail = q.child_status(c["id"])
            assert_eq(len(detail["children"]), 4, "two rounds x width 2")
            assert_true(all(x["status"] == "done" for x in detail["children"]))
            assert_true(c["result"] is not None and "collected" in c["result"])
        # 任何一个子检查在整棵树上都只有一条 accepted/done 的结果行
        con = sqlite3.connect(db)
        try:
            n = con.execute(
                "SELECT COUNT(*) FROM children WHERE run_id=? AND status='done'",
                (rid,),
            ).fetchone()[0]
            assert_eq(n, 4 + 4 * 4, "4 top + 16 grandchildren all archived")
            inflight = con.execute(
                "SELECT COUNT(*) FROM children WHERE status IN "
                "('admitted','claimed')"
            ).fetchone()[0]
            assert_eq(inflight, 0)
        finally:
            con.close()
        tex.append(1)
        assert_eq(tex, [1])
    finally:
        q.close()
        _cleanup(db)


@check("nested child suspension frees its global slot; cap=1 still rotates")
def test_nested_slot_release_and_cap():
    clk = Clock()
    db = tmpdb()
    q = Queue(db, lease_seconds=30, max_inflight_children=1, clock=clk)
    try:
        rid = q.submit_run("top", {})
        a = q.claim_run("main")
        q.pause_run(rid, "main", a.lease.token,
                    PauseCommand(children=["A"], state={}, run_check=True))
        # 唯一名额放行给 A；A 领取后自己挂起，交出一批下级
        ch_a = q.claim_child("w1")
        assert_eq(ch_a.name, "A")
        assert_eq(q.run_status(rid)["inflight_children"], 1, "A holds the slot")
        q.pause_child(ch_a.child_id, "w1", ch_a.lease.token,
                      PauseCommand(children=["a0", "a1"], state={"in": "A"},
                                   run_check=True))
        # A 让出名额：不再占；下级排队，上限 1 只放行一个
        st = q.run_status(rid)
        assert_eq(st["inflight_children"], 1, "one of A's children admitted")
        assert_eq(st["children"][0]["status"], "paused", "A itself suspended")
        assert_eq(q.child_status(ch_a.child_id)["child"]["status"], "paused")
        sub = q.child_status(ch_a.child_id)
        assert_eq([c["status"] for c in sub["children"]],
                  ["admitted", "waiting"])
        # 执行 A 的两个下级
        for _ in range(2):
            c = q.claim_child("w1")
            q.submit_child_result(c.child_id, "w1", c.lease.token,
                                  result={"leaf": c.name})
        # 下级齐全 -> A 被重新放回名额队列并领取续跑（带状态与下级结果）
        resumed = q.claim_child("w2")
        assert_eq(resumed.child_id, ch_a.child_id)
        assert_eq(resumed.context["state"], {"in": "A"})
        assert_eq(len(resumed.context["last_batch_results"]), 2)
        # A 交出唯一最终结果 -> 主检查续跑
        ack = q.submit_child_result(resumed.child_id, "w2", resumed.lease.token,
                                    result={"final": "A"})
        assert_true(ack["batch_complete"] and ack["main_run_requeued"])
        st = q.run_status(rid)
        assert_eq(st["status"], "admitted")
        assert_eq(st["children"][0]["result"], {"final": "A"})
        assert_eq(st["inflight_children"], 0)
    finally:
        q.close()
        _cleanup(db)


@check("stale child suspend/result rejected after takeover; flow unchanged")
def test_stale_reports_isolation_nested():
    clk = Clock()
    db = tmpdb()
    q = Queue(db, lease_seconds=5, max_inflight_children=1, clock=clk)
    try:
        rid = q.submit_run("top", {})
        a = q.claim_run("main")
        q.pause_run(rid, "main", a.lease.token,
                    PauseCommand(children=["A"], state={}, run_check=True))
        old = q.claim_child("w1")
        # 租约过期：仍占名额，别人拿不到新名额
        clk.advance(6)
        assert_eq(q.run_status(rid)["inflight_children"], 1,
                  "expired claim still holds the only slot")
        new = q.claim_child("w2")
        assert_eq(new.child_id, old.child_id)
        assert_true(new.lease.token != old.lease.token)
        # 旧持有者迟到的“挂起”被拒；它不能重新排队、不能改变流程
        try:
            q.pause_child(old.child_id, "w1", old.lease.token,
                          PauseCommand(children=["x0"], state={"late": 1},
                                       run_check=True))
        except ConflictError as exc:
            assert_eq(exc.reason, "stale_lease")
        else:
            raise AssertionError("late suspend must be rejected")
        # 旧持有者迟到的“结果”也被拒
        try:
            q.submit_child_result(old.child_id, "w1", old.lease.token,
                                  result="late")
        except ConflictError as exc:
            assert_eq(exc.reason, "stale_lease")
        else:
            raise AssertionError("late result must be rejected")
        st = q.run_status(rid)
        assert_eq(st["children"][0]["status"], "claimed")
        assert_eq(q.child_status(old.child_id)["children"], [],
                  "late batch was not inserted")
        # 新持有者正常交回结果
        q.submit_child_result(new.child_id, "w2", new.lease.token, result="ok")
        assert_eq(q.run_status(rid)["children"][0]["result"], "ok")
        assert_eq(q.run_status(rid)["status"], "admitted")
    finally:
        q.close()
        _cleanup(db)


@check("cancel main run stops all levels; late nested reports cannot revive it")
def test_cancel_all_levels_nested():
    clk = Clock()
    db = tmpdb()
    q = Queue(db, lease_seconds=5, max_inflight_children=1, clock=clk)
    try:
        rid = q.submit_run("top", {})
        a = q.claim_run("main")
        q.pause_run(rid, "main", a.lease.token,
                    PauseCommand(children=["A", "B"], state={}, run_check=True))
        ch_a = q.claim_child("w1")
        q.pause_child(ch_a.child_id, "w1", ch_a.lease.token,
                      PauseCommand(children=["a0", "a1"], state={},
                                   run_check=True))
        # 此时 A=paused，a0 已放行占名额，B 与 a1 在等；取消主检查
        assert_eq(q.run_status(rid)["inflight_children"], 1)
        q.cancel_run(rid, "operator cancel")
        st = q.run_status(rid)
        assert_eq(st["status"], "cancelled")
        assert_eq(st["inflight_children"], 0, "all slots released")
        # 所有层级的未完成子检查都被取消
        con = sqlite3.connect(db)
        try:
            rows = con.execute(
                "SELECT status, COUNT(*) FROM children WHERE run_id=? GROUP BY status",
                (rid,),
            ).fetchall()
        finally:
            con.close()
        statuses = dict(rows)
        assert_eq(statuses.get("cancelled"), 4, "A,B,a0,a1 all cancelled")
        assert_eq(statuses.get("admitted", 0), 0)
        # a0 的旧持有者迟到报告一律拒收，流程不能重新可领
        try:
            q.submit_child_result(ch_a.child_id, "w1", ch_a.lease.token,
                                  result="late")
        except ConflictError:
            pass
        else:
            raise AssertionError("late result after cancel must be rejected")
        assert_true(q.claim_run("main2") is None, "cancelled run not claimable")
        assert_true(q.claim_child("w3") is None, "no child claimable")
        assert_eq(q.run_status(rid)["status"], "cancelled")
    finally:
        q.close()
        _cleanup(db)


@check("cancel a nested child cascades to its subtree and re-queues parent")
def test_cancel_nested_subtree():
    db = tmpdb()
    q = Queue(db, lease_seconds=10, max_inflight_children=4)
    try:
        rid = q.submit_run("top", {})
        a = q.claim_run("main")
        q.pause_run(rid, "main", a.lease.token,
                    PauseCommand(children=["A"], state={"top": 1},
                                 run_check=True))
        ch_a = q.claim_child("w1")
        q.pause_child(ch_a.child_id, "w1", ch_a.lease.token,
                      PauseCommand(children=["a0", "a1"], state={},
                                   run_check=True))
        # 取消 A -> A 及 a0/a1 一并取消；A 所在的顶层批次因此齐全，主检查续跑
        q.cancel_child(ch_a.child_id, "drop A")
        detail = q.child_status(ch_a.child_id)
        assert_eq(detail["child"]["status"], "cancelled")
        assert_eq([c["status"] for c in detail["children"]],
                  ["cancelled", "cancelled"])
        st = q.run_status(rid)
        assert_eq(st["status"], "admitted", "main run re-queued after batch closed")
        # 主检查续跑时能看到被取消的批次（没有结果）
        resumed = q.claim_run("main2")
        assert_true(resumed is not None)
        assert_eq(resumed.context["state"], {"top": 1})
        assert_eq([r["status"] for r in resumed.context["last_batch_results"]],
                  ["cancelled"])
        assert_true(resumed.context["last_batch_results"][0]["result"] is None)
        q.complete_run(rid, "main2", resumed.lease.token, result={"ok": True})
        assert_eq(q.run_status(rid)["status"], "done")
    finally:
        q.close()
        _cleanup(db)


# ------------------------------------- 7. 强杀恢复：多层流程 / 待接手 / 续跑关系
@check("force stop mid-nested-flow, restart from same db resumes every level")
def test_force_restart_nested():
    db = tmpdb()
    q = Queue(db, lease_seconds=1, max_inflight_children=1)
    rid = q.submit_run("chain", {"rounds": 2, "width": 2, "depth": 2})
    # 跑到某一层子检查挂起、下级结果部分被接纳为止
    a = q.claim_run("main")
    main_ctx = a.context
    outcome = chain_check(main_ctx)
    q.pause_run(rid, "main", a.lease.token,
                PauseCommand(children=outcome.children, state=outcome.state,
                             run_check=True))
    # 领一个顶层子检查并让它挂起，再接纳它的一部分下级
    child = q.claim_child("worker")
    child_outcome = chain_check(child.context)
    q.pause_child(child.child_id, "worker", child.lease.token,
                  PauseCommand(children=child_outcome.children,
                               state=child_outcome.state, run_check=True))
    # 接纳该子检查下的一个下级；期间可能先领到别的顶层子检查，也一并接纳，
    # 直到拿到属于 child 的下级。
    accepted_before = 0
    for _ in range(8):
        g = q.claim_child("worker")
        if g is None:
            break
        if g.parent_child_id != child.child_id:
            q.submit_child_result(g.child_id, "worker", g.lease.token,
                                  result={"leaf": g.name})
            continue
        q.submit_child_result(g.child_id, "worker", g.lease.token,
                              result={"leaf": g.name})
        accepted_before += 1
        break
    assert_eq(accepted_before, 1)
    held = q.claim_child("worker")  # 这个下级被领走后进程“失联”
    assert_true(held is not None)
    assert_eq(held.parent_child_id, child.child_id)
    q.stop()
    q.close()

    # 用同一 db 重启：已接纳结果保留，待接手（过期 claimed）回来，续跑关系仍在
    time.sleep(1.1)  # 原租约 1s
    q2 = Queue(db, lease_seconds=0.5, max_inflight_children=1)
    try:
        st = q2.run_status(rid)
        assert_eq(st["status"], "paused")
        top = st["children"]
        # 顶层某子检查处于 paused（等自己下级），已接纳的孙子结果还在
        paused_top = [c for c in top if c["status"] == "paused"]
        assert_eq(len(paused_top), 1)
        detail = q2.child_status(paused_top[0]["id"])
        assert_eq(detail["child"]["status"], "paused")
        accepted = [c for c in detail["children"] if c["status"] in ("accepted", "done")]
        assert_eq(len(accepted), accepted_before,
                  "accepted grandchild results survived restart")
        # 待接手的执行（held）仍在并重新可领；它仍占名额（上限 1，没有多放）
        assert_eq(st["inflight_children"], 1)
        reclaimed = q2.claim_child("after-kill")
        assert_true(reclaimed is not None)
        q2.submit_child_result(reclaimed.child_id, "after-kill",
                               reclaimed.lease.token, result={"leaf": "recovered"})

        w = Worker(q2, owner="after-kill", poll_interval=0.002, verbose=False,
                   idle_exit_after=0)
        w.run()
        st = q2.run_status(rid)
        assert_eq(st["status"], "done")
        assert_eq(st["inflight_children"], 0)
        # 顶层 2 轮，每轮 2 个子检查结果被累计进 collected
        assert_eq(st["result"]["rounds"], 2)
        assert_eq(len(st["result"]["collected"]), 4)
        con = sqlite3.connect(db)
        try:
            left = con.execute(
                "SELECT COUNT(*) FROM children WHERE run_id=? "
                "AND status NOT IN ('done','cancelled')", (rid,)
            ).fetchone()[0]
            assert_eq(left, 0, "every level fully archived")
            top = con.execute(
                "SELECT COUNT(*) FROM children WHERE run_id=? "
                "AND parent_child_id IS NULL", (rid,)
            ).fetchone()[0]
            assert_eq(top, 4, "two top rounds x width 2")
            # 被强杀打断的那个子检查：它的 4 个孙子全部归档（含待接手后补交的）
            subs = con.execute(
                "SELECT COUNT(*) FROM children WHERE parent_child_id=? "
                "AND status='done'", (child.child_id,)
            ).fetchone()[0]
            assert_eq(subs, 4, "resumed child archived its grandchildren")
        finally:
            con.close()
    finally:
        q2.close()
        _cleanup(db)


@check("real processes: sigkill mid-nested flow, restart on cap=1 finishes all levels")
def test_process_sigkill_nested():
    db = tmpdb()
    seed = Queue(db, lease_seconds=1, max_inflight_children=1)
    rid = seed.submit_run("chain", {"rounds": 3, "width": 3, "depth": 2})
    seed.close()

    env = dict(os.environ, PYTHONPATH=str(ROOT))
    proc = subprocess.Popen(
        [sys.executable, "-m", "release_queue", "worker", "--db", db,
         "--lease-seconds", "1", "--max-children", "1",
         "--poll", "0.005", "--quiet"],
        env=env, cwd=str(ROOT),
    )
    q = Queue(db, lease_seconds=1)
    try:
        # 等到出现“已挂起的子检查 + 已有少量下级结果”再强杀，确保跨越多个层级
        deadline = time.time() + 15
        killed_state = None
        while time.time() < deadline:
            st = q.run_status(rid)
            paused = [c for c in st["children"] if c["status"] == "paused"]
            grand_accepted = 0
            for c in st["children"]:
                d = q.child_status(c["id"])
                grand_accepted += sum(
                    1 for x in d["children"]
                    if x["status"] in ("accepted", "done")
                )
            if paused and grand_accepted >= 1:
                killed_state = (len(st["children"]), grand_accepted)
                break
            time.sleep(0.005)
        assert_true(killed_state is not None, "never reached a nested paused state")
    finally:
        q.close()
    proc.kill()
    proc.wait(timeout=5)

    q2 = Queue(db, lease_seconds=0.5, max_inflight_children=1)
    try:
        time.sleep(1.1)  # 让遗留租约过期；待接手仍占名额、上限不超额
        w = Worker(q2, owner="after-kill", poll_interval=0.002, verbose=False,
                   idle_exit_after=0)
        w.run()
        st = q2.run_status(rid)
        assert_eq(st["status"], "done")
        assert_eq(st["inflight_children"], 0)
        con = sqlite3.connect(db)
        try:
            left = con.execute(
                "SELECT COUNT(*) FROM children WHERE run_id=? "
                "AND status NOT IN ('done','cancelled')", (rid,)
            ).fetchone()[0]
            assert_eq(left, 0, "every level fully archived after restart")
            # 顶层 3 轮 x 3 个直属；每个再 3 轮 x 3 个孙子
            top = con.execute(
                "SELECT COUNT(*) FROM children WHERE run_id=? "
                "AND parent_child_id IS NULL", (rid,)
            ).fetchone()[0]
            assert_eq(top, 9)
            n = con.execute(
                "SELECT COUNT(*) FROM children WHERE run_id=?", (rid,)
            ).fetchone()[0]
            assert_eq(n, 9 + 9 * 9)
        finally:
            con.close()
    finally:
        q2.close()
        _cleanup(db)


def main() -> int:
    print("\n== release_queue integration tests ==\n")
    start = time.monotonic()
    tests = [
        test_multi_round_single_worker,
        test_shared_cap_round_robin,
        test_cap_includes_expired_claims,
        test_lease_takeover,
        test_main_lease_expiry_mid_batch,
        test_force_restart,
        test_single_advance_per_batch,
        test_http_api,
        test_process_sigkill,
        test_nested_multi_round_single_worker,
        test_nested_slot_release_and_cap,
        test_stale_reports_isolation_nested,
        test_cancel_all_levels_nested,
        test_cancel_nested_subtree,
        test_force_restart_nested,
        test_process_sigkill_nested,
    ]
    for t in tests:
        t()
    elapsed = time.monotonic() - start
    print(f"\n{len(PASSED)} passed, {len(FAILED)} failed  in {elapsed:.2f}s")
    if FAILED:
        print("FAILED:", ", ".join(FAILED))
        return 1
    if elapsed > 80:
        print("WARNING: test suite exceeded 80s budget")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
