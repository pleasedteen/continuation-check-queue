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

这里内置两个示例：

``fanout``
    第一次运行把 ``params.fan`` 个依赖项一次性交出去（也可以分批，用
    ``params.batch_size`` 控制每批数量）。每轮续跑累计上一批结果，直到累计
    数量达到 ``params.fan``，最后做一次汇总。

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


BUILTIN_CHECKS: dict[str, CheckFn] = {
    "fanout": fanout_check,
    "slow": slow_check,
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
