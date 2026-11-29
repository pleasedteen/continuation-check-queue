"""示例检查：可暂停/续跑的“主检查”，以及本地模拟子检查执行器。

主检查约定
==========
检查函数签名::

    def check(ctx: dict) -> CheckOutcome
    # ctx = {
    #   "run_id", "check_name", "params",
    #   "state": <上次暂停交回的状态，首次运行为 None>,
    #   "last_batch_no": <最近一批已齐全的批次号，或 None>,
    #   "last_batch_results": [{child_id, idx, name, payload, result, error}, ...],
    # }

返回 ``CheckOutcome``：
  * ``CheckOutcome.pause(children, run_check=True)``：交回整批子检查并暂停；
    ``state`` 可夹带任意 JSON 状态。子检查全部接纳后自动续跑。
  * ``CheckOutcome.done(result)``：完成主检查。
  * 抛异常 -> 主检查以 cancelled + error 结束。

子检查也可以是多层的
====================
子检查的执行函数与主检查同构（``ctx`` 额外带 ``child_id`` / ``name`` /
``payload``），返回同样的 ``CheckOutcome``：

* ``pause``：该子检查自己也交出一批下级检查并让出名额；下级齐全且
  ``run_check=True`` 时带着 ``state`` 和上一批结果重新排队续跑，可以再来一轮。
* ``done``：向父级交回**一份**最终结果。上层永远只看到这一个结果，不会看到
  它内部挂起过几轮、派发过多少下级。

``run_child_check(queue, claimed, outcome)`` 负责把一次子检查执行写回队列。

``fanout``
    第一次运行把 ``params.fan`` 个依赖项一次性交出去（也可以分批，用
    ``params.batch_size`` 控制每批数量）。每轮续跑累计上一批结果，直到累计
    数量达到 ``params.fan``，最后做一次汇总。

``chain``（子检查）
    每轮派发 ``params.width`` 个下级，共 ``params.rounds`` 轮，用于验证
    多层挂起/续跑与共享名额。

``slow``
    仅用于演示/测试：跑 ``params.seconds`` 秒后完成，可配合租约超时观察接手。
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from .core import PauseCommand, Queue


@dataclass
class CheckOutcome:
    """主检查一次执行的结果：完成，或暂停并交出一批子检查。"""

    children: list = field(default_factory=list)
    state: Any = None
    run_check: bool = False
    result: Any = None
    finished: bool = False

    @classmethod
    def pause(
        cls,
        children,
        *,
        state: Any = None,
        run_check: bool = True,
    ) -> "CheckOutcome":
        return cls(children=list(children), state=state, run_check=run_check)

    @classmethod
    def done(cls, result: Any = None) -> "CheckOutcome":
        return cls(result=result, finished=True)


CheckFn = Callable[[dict], CheckOutcome]


def run_main_check(queue: Queue, run_id: str, outcome: CheckOutcome,
                   owner: str, token: int) -> str:
    """主检查如何把一次执行结果写回队列。返回本次写入的语义。"""
    if outcome.finished:
        queue.complete_run(run_id, owner, token, result=outcome.result)
        return "done"
    command = PauseCommand(
        children=outcome.children,
        state=outcome.state,
        run_check=outcome.run_check,
    )
    queue.pause_run(run_id, owner, token, command)
    return "paused"


def run_child_check(queue: Queue, claimed, outcome: CheckOutcome) -> str:
    """子检查如何把一次执行结果写回队列（与 ``run_main_check`` 对称）。

    ``claimed`` 是 ``ClaimedChild``：``done`` 向父级交回一份最终结果；
    ``pause`` 交出整批下级并让出名额，等下级齐全后续跑。
    """
    if outcome.finished:
        queue.submit_child_result(
            claimed.child_id, claimed.lease.owner, claimed.lease.token,
            result=outcome.result,
        )
        return "done"
    command = PauseCommand(
        children=outcome.children,
        state=outcome.state,
        run_check=outcome.run_check,
    )
    queue.pause_child(claimed.child_id, claimed.lease.owner,
                      claimed.lease.token, command)
    return "paused"


# --------------------------------------------------------------------- 示例主检查
def fanout_check(ctx: dict) -> CheckOutcome:
    """把 N 个依赖项分多批交出去，每批结果累计后再继续，最后汇总。"""
    params = ctx.get("params") or {}
    fan = int(params.get("fan", 8))
    batch_size = max(1, int(params.get("batch_size", fan)))

    state = ctx.get("state") or {"completed": [], "batches": 0}
    completed = list(state.get("completed", []))
    served = {item["name"] for item in ctx.get("last_batch_results") or []}
    completed.extend(sorted(served))
    completed = sorted(set(completed))

    if len(completed) >= fan:
        return CheckOutcome.done(
            {
                "check": "fanout",
                "fan": fan,
                "batches": state.get("batches", 0),
                "completed": completed,
                "digest": hashlib.sha256(
                    "|".join(completed).encode()
                ).hexdigest()[:16],
            }
        )

    remaining = [f"dep-{i:04d}" for i in range(fan) if f"dep-{i:04d}" not in completed]
    this_batch = remaining[:batch_size]
    children = [
        {"name": name, "payload": {"job": params.get("job", "default"), "dep": name}}
        for name in this_batch
    ]
    return CheckOutcome.pause(
        children,
        state={
            "completed": completed,
            "batches": int(state.get("batches", 0)) + 1,
        },
        run_check=True,
    )


def slow_check(ctx: dict) -> CheckOutcome:
    params = ctx.get("params") or {}
    time.sleep(float(params.get("seconds", 0.2)))
    return CheckOutcome.done(
        {"check": "slow", "slept": float(params.get("seconds", 0.2)),
         "state": ctx.get("state")}
    )


def chain_check(ctx: dict) -> CheckOutcome:
    """多层示例：每轮派发 ``width`` 个下级、共 ``rounds`` 轮，然后交回汇总。

    作为主检查或子检查都能用（子检查的配置来自自身 ``payload``）。
    ``depth`` 控制还能再往下嵌套几层；``state`` 记录已完成的轮数与累计结果，
    因此无论被哪个进程领取、中途是否被接手，续跑都能接着上一轮。
    """
    params = ctx.get("params") or ctx.get("payload") or {}
    rounds = max(1, int(params.get("rounds", 2)))
    width = max(1, int(params.get("width", 2)))
    depth = int(params.get("depth", 2))

    state = ctx.get("state") or {"rounds_done": 0, "collected": []}
    collected = list(state.get("collected", []))
    for item in ctx.get("last_batch_results") or []:
        collected.append(
            {"name": item["name"], "value": item.get("result"),
             "error": item.get("error")}
        )
    rounds_done = int(state.get("rounds_done", 0))
    if ctx.get("last_batch_no") is not None:
        rounds_done += 1
    if rounds_done >= rounds or depth <= 0:
        return CheckOutcome.done(
            {
                "check": "chain",
                "name": ctx.get("name"),
                "rounds": rounds_done,
                "width": width,
                "depth": depth,
                "collected": collected,
            }
        )
    r = rounds_done
    base = ctx.get("name") or ctx.get("run_id")
    children = [
        {
            "name": f"{base}-r{r}-w{w}",
            "payload": {
                "check": "chain",
                "rounds": rounds,
                "width": width,
                "depth": depth - 1,
                "round": r,
                "slot": w,
            },
        }
        for w in range(width)
    ]
    return CheckOutcome.pause(
        children,
        state={"rounds_done": rounds_done, "collected": collected},
        run_check=True,
    )


BUILTIN_CHECKS: dict[str, CheckFn] = {
    "fanout": fanout_check,
    "slow": slow_check,
    "chain": chain_check,
}


# ------------------------------------------------------------------ 子检查执行器
@dataclass
class ChildOutcome:
    result: Any = None
    error: Optional[str] = None


def simulate_child(name: str, payload: Any) -> ChildOutcome:
    """本地模拟子检查：做一个确定性的“检查”，永远成功。

    也可用 ``payload.simulate`` 注入失败或延时：
      {"simulate": {"fail": true}}  /  {"simulate": {"sleep": 0.05}}
    """
    simulate = (payload or {}).get("simulate") if isinstance(payload, dict) else None
    simulate = simulate or {}
    sleep = float(simulate.get("sleep", 0))
    if sleep:
        time.sleep(sleep)
    if simulate.get("fail"):
        return ChildOutcome(error=f"simulated failure in {name}")
    digest = hashlib.sha256(str(payload).encode()).hexdigest()[:12]
    return ChildOutcome(
        result={"dep": name, "ok": True, "fingerprint": digest,
                "job": (payload or {}).get("job")}
    )


def make_child_runner(fn: Callable[[str, Any], ChildOutcome] = simulate_child):
    return fn


def describe_status(status: dict) -> str:
    """把 run_status 压成一段人可读摘要（CLI/README 演示用）。"""
    lines = [
        f"run {status['run_id']} [{status['check_name']}] status={status['status']}"
        f"  inflight={status['inflight_children']}/{status['max_inflight_children']}"
    ]
    for b in status["batches"]:
        lines.append(
            f"  batch {b['batch_no']}: total={b['total']} completed={b['completed']}"
            f" admitted_or_claimed={b['admitted_or_claimed']}"
            f" waiting_for_slot={b['waiting_for_slot']}"
        )
    waiting = sum(1 for c in status["children"] if c["waiting_for_slot"])
    admitted = sum(1 for c in status["children"] if c["status"] in ("admitted", "claimed"))
    if waiting or admitted:
        lines.append(f"  child slots: admitted/claimed={admitted} waiting={waiting}")
    if status["result"] is not None:
        lines.append(f"  result={status['result']}")
    return "\n".join(lines)
