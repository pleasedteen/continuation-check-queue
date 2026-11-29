"""独立工作进程：反复领取主检查 / 子检查并执行。

一个工作进程可以：
  * ``--role both``   同时领取主检查和子检查（默认，单进程也能跑完流程）
  * ``--role main``   只跑主检查
  * ``--role child``  只跑子检查

工作进程通过原子领取（BEGIN IMMEDIATE + 过期接手）竞争执行位；租约有效期内
同一任务只会被一个进程持有。主检查和子检查都用同一套检查函数接口：一次执行
既可以返回最终结果，也可以再交出一批下级并挂起（见 ``checks.py``），因此
多层的子检查在同一个 worker 里也能一轮轮跑完。
默认常驻；``--idle-exit-after`` 空闲 N 秒后退出，``--max-tasks`` 做够 N 项后退出。
"""

from __future__ import annotations

import argparse
import os
import random
import signal
import socket
import sys
import time

from .checks import (
    BUILTIN_CHECKS,
    ChildOutcome,
    run_child_check,
    run_main_check,
    simulate_child,
)
from .core import ConflictError, Queue, QueueStoppedError


class Worker:
    def __init__(
        self,
        queue: Queue,
        *,
        owner: str,
        role: str = "both",
        poll_interval: float = 0.1,
        idle_exit_after: float | None = None,
        max_tasks: int | None = None,
        verbose: bool = True,
        child_fn=simulate_child,
        checks=None,
    ):
        self.queue = queue
        self.owner = owner
        self.role = role
        self.poll_interval = poll_interval
        self.idle_exit_after = idle_exit_after
        self.max_tasks = max_tasks
        self.verbose = verbose
        self.child_fn = child_fn
        self.checks = dict(BUILTIN_CHECKS)
        if checks:
            self.checks.update(checks)
        self._stop = False
        self.tasks_done = 0
        self.last_error: str | None = None

    # ------------------------------------------------------------------ 日志
    def log(self, msg: str) -> None:
        if self.verbose:
            print(f"[{self.owner}] {msg}", flush=True)

    # ------------------------------------------------------------------ 停止
    def request_stop(self, *_args) -> None:
        self._stop = True

    def _install_signal_handlers(self) -> None:
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                signal.signal(sig, self.request_stop)
            except (ValueError, OSError):
                pass  # 非主线程时忽略

    # ------------------------------------------------------------------ 主循环
    def run(self) -> int:
        """工作循环。

        * 有工作就一直干；
        * 空闲达到 ``idle_exit_after`` 秒后退出（``0`` 表示一空闲就退出）；
        * ``idle_exit_after is None`` 时一直常驻，直到 SIGTERM/SIGINT。
        """
        self._install_signal_handlers()
        self.queue.register_process(self.owner)
        idle_since = time.monotonic()
        try:
            while not self._stop:
                if self.max_tasks is not None and self.tasks_done >= self.max_tasks:
                    break
                worked = self.tick()
                if worked:
                    idle_since = time.monotonic()
                    continue
                if (
                    self.idle_exit_after is not None
                    and time.monotonic() - idle_since >= self.idle_exit_after
                ):
                    break
                time.sleep(self.poll_interval)
        except QueueStoppedError:
            self.log("queue stopped; exiting")
        finally:
            try:
                self.queue.unregister_process(self.owner)
            except Exception:
                pass
        return 0

    def tick(self) -> bool:
        """尝试做一件工作。返回是否做了工作。"""
        if self.role in ("child", "both"):
            if self._do_child():
                return True
        if self.role in ("main", "both"):
            if self._do_main():
                return True
        return False

    # -------------------------------------------------------------- 子检查
    def _do_child(self) -> bool:
        claimed = self.queue.claim_child(self.owner)
        if claimed is None:
            return False
        # 用子检查 payload 里的 ``check`` 指定要执行的检查函数（可以再嵌套）；
        # 没有则退回简单的 child_fn(name, payload) -> ChildOutcome。
        payload = claimed.payload if isinstance(claimed.payload, dict) else {}
        check_name = payload.get("check")
        check_fn = self.checks.get(check_name) if check_name else None
        try:
            self.log(f"child #{claimed.child_id} {claimed.name} start")
            if check_fn is not None:
                outcome = check_fn(claimed.context)
            else:
                outcome = self.child_fn(claimed.name, claimed.payload)
        except Exception as exc:  # 执行器崩溃也按一次失败结果接纳，释放名额
            outcome = ChildOutcome(result=None, error=f"runner crashed: {exc}")
        if check_fn is not None and not isinstance(outcome, ChildOutcome):
            if not outcome.finished:
                # 子检查自己要挂起：交出状态和整批下级，让出名额
                try:
                    run_child_check(self.queue, claimed, outcome)
                except ConflictError as exc:
                    self.log(
                        f"child #{claimed.child_id} pause rejected: {exc.reason}"
                    )
                    self.last_error = exc.reason
                    return True
                self.tasks_done += 1
                self.log(
                    f"child #{claimed.child_id} {claimed.name} paused with "
                    f"{len(outcome.children)} children"
                    f"{' (will resume)' if outcome.run_check else ''}"
                )
                return True
            result, error = outcome.result, None
        else:
            result, error = outcome.result, outcome.error
        try:
            ack = self.queue.submit_child_result(
                claimed.child_id, self.owner, claimed.lease.token,
                result=result, error=error,
            )
        except ConflictError as exc:
            # 租约过期被别人接手：迟到的结果不能改变流程
            self.log(f"child #{claimed.child_id} result rejected: {exc.reason}")
            self.last_error = exc.reason
            return True
        self.tasks_done += 1
        state = "error" if error else "ok"
        extra = ""
        if ack.get("main_run_requeued"):
            extra = " (main run requeued)"
        elif ack.get("parent_child_requeued"):
            extra = " (parent child requeued)"
        self.log(f"child #{claimed.child_id} {claimed.name} {state}{extra}")
        return True

    # -------------------------------------------------------------- 主检查
    def _do_main(self) -> bool:
        claimed = self.queue.claim_run(self.owner)
        if claimed is None:
            return False
        fn = self.checks.get(claimed.check_name)
        if fn is None:
            self.log(f"unknown check {claimed.check_name!r}; failing run")
            try:
                self.queue.fail_run(
                    claimed.run_id, self.owner, claimed.lease.token,
                    f"unknown check_name: {claimed.check_name}",
                )
            except ConflictError as exc:
                self.log(f"fail_run rejected: {exc.reason}")
            return True
        ctx = claimed.context
        self.log(
            f"main {claimed.run_id} {claimed.check_name} start"
            f" state={'resumed' if ctx.get('state') is not None else 'fresh'}"
            f" last_batch={ctx.get('last_batch_no')}"
        )
        try:
            outcome = fn(ctx)
        except Exception as exc:
            self.log(f"main {claimed.run_id} crashed: {exc}; marking failed")
            try:
                self.queue.fail_run(
                    claimed.run_id, self.owner, claimed.lease.token,
                    f"{type(exc).__name__}: {exc}",
                )
            except ConflictError as rej:
                self.log(f"fail_run rejected: {rej.reason}")
            self.tasks_done += 1
            return True
        try:
            phase = run_main_check(
                self.queue, claimed.run_id, outcome, self.owner, claimed.lease.token
            )
        except ConflictError as exc:
            # 旧进程迟到的报告：流程不变
            self.log(
                f"main {claimed.run_id} result rejected ({exc.reason}); "
                "another worker owns it now"
            )
            self.last_error = exc.reason
            return True
        self.tasks_done += 1
        if phase == "paused":
            self.log(
                f"main {claimed.run_id} paused with {len(outcome.children)} children"
                f"{' (will resume)' if outcome.run_check else ''}"
            )
        else:
            self.log(f"main {claimed.run_id} done")
        return True


def make_owner(prefix: str = "worker") -> str:
    return f"{prefix}-{socket.gethostname()}-{os.getpid()}-{random.randrange(1 << 20):05x}"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Run a release-queue worker")
    p.add_argument("--db", required=True, help="SQLite database path")
    p.add_argument("--role", choices=["both", "main", "child"], default="both")
    p.add_argument("--owner", default=None, help="worker identity (default: generated)")
    p.add_argument("--lease-seconds", type=float, default=None)
    p.add_argument("--poll", type=float, default=0.1)
    p.add_argument("--idle-exit-after", type=float, default=None,
                   help="exit after N idle seconds (0 = exit as soon as idle)")
    p.add_argument("--max-tasks", type=int, default=None)
    p.add_argument("--quiet", action="store_true")
    args = p.parse_args(argv)

    kwargs = {}
    if args.lease_seconds is not None:
        kwargs["lease_seconds"] = args.lease_seconds
    queue = Queue(args.db, **kwargs)
    worker = Worker(
        queue,
        owner=args.owner or make_owner(),
        role=args.role,
        poll_interval=args.poll,
        idle_exit_after=args.idle_exit_after,
        max_tasks=args.max_tasks,
        verbose=not args.quiet,
    )
    try:
        return worker.run()
    finally:
        queue.close()


if __name__ == "__main__":
    sys.exit(main())
