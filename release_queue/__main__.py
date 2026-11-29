"""命令行入口。

    python -m release_queue serve    --db queue.db --port 8765 --lease-seconds 15
    python -m release_queue worker   --db queue.db --role both
    python -m release_queue submit   --check fanout --params '{"fan": 5}'
    python -m release_queue status   <run_id>
    python -m release_queue result   <run_id>
    python -m release_queue demo     # 单进程跑通多轮暂停 + 续跑
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.request

from .core import Queue


def _http(base: str, method: str, path: str, body=None) -> dict:
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base.rstrip("/") + path, data=data,
                                 headers=headers, method=method)
    with urllib.request.urlopen(req) as resp:
        return json.loads(resp.read().decode())


def cmd_serve(args) -> int:
    from .api import serve

    serve(
        args.db,
        args.host,
        args.port,
        lease_seconds=args.lease_seconds,
        max_inflight_children=args.max_children,
        verbose=args.verbose,
    )
    return 0


def cmd_worker(args) -> int:
    from .worker import Worker, make_owner

    kwargs = {"lease_seconds": args.lease_seconds}
    if args.max_children is not None:
        kwargs["max_inflight_children"] = args.max_children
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


def cmd_submit(args) -> int:
    params = json.loads(args.params) if args.params else {}
    if args.api:
        out = _http(args.api, "POST", "/runs",
                    {"check_name": args.check, "params": params})
        print(out["run_id"])
        return 0
    queue = Queue(args.db, max_inflight_children=args.max_children)
    try:
        run_id = queue.submit_run(args.check, params, run_id=args.run_id)
    finally:
        queue.close()
    print(run_id)
    return 0


def cmd_status(args) -> int:
    if args.api:
        out = _http(args.api, "GET", f"/runs/{args.run_id}")
    else:
        queue = Queue(args.db)
        try:
            out = queue.run_status(args.run_id)
        finally:
            queue.close()
    from .checks import describe_status

    print(describe_status(out))
    if args.json:
        print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def cmd_result(args) -> int:
    if args.api:
        out = _http(args.api, "GET", f"/runs/{args.run_id}/result")
    else:
        queue = Queue(args.db)
        try:
            out = queue.result(args.run_id)
        finally:
            queue.close()
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def cmd_child(args) -> int:
    if args.api:
        out = _http(args.api, "GET", f"/children/{args.child_id}")
    else:
        queue = Queue(args.db)
        try:
            out = queue.child_status(int(args.child_id))
        finally:
            queue.close()
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def cmd_demo(args) -> int:
    from .checks import describe_status, fanout_check, run_main_check, simulate_child
    from .core import PauseCommand

    db = args.db
    queue = Queue(db, lease_seconds=args.lease_seconds,
                  max_inflight_children=args.max_children)
    run_id = queue.submit_run("fanout", {"fan": args.fan, "batch_size": args.batch})
    print(f"submitted {run_id}")
    owner = "demo-worker"
    for _ in range(100):
        claimed = queue.claim_run(owner)
        if claimed is not None:
            fn = {"fanout": fanout_check}[claimed.check_name]
            phase = run_main_check(
                queue, claimed.run_id, fn(claimed.context),
                owner, claimed.lease.token,
            )
            print(describe_status(queue.run_status(run_id)))
            if phase == "done":
                break
            continue
        child = queue.claim_child(owner)
        if child is not None:
            outcome = simulate_child(child.name, child.payload)
            queue.submit_child_result(
                child.child_id, owner, child.lease.token,
                result=outcome.result, error=outcome.error,
            )
            continue
        break
    print(json.dumps(queue.result(run_id), ensure_ascii=False, indent=2))
    queue.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="release_queue",
                                description="SQLite-backed release check queue")
    sub = p.add_subparsers(dest="command", required=True)

    sp = sub.add_parser("serve", help="run the HTTP API")
    sp.add_argument("--db", required=True)
    sp.add_argument("--host", default="127.0.0.1")
    sp.add_argument("--port", type=int, default=8765)
    sp.add_argument("--lease-seconds", type=float, default=15.0)
    sp.add_argument("--max-children", type=int, default=None)
    sp.add_argument("--verbose", action="store_true")
    sp.set_defaults(func=cmd_serve)

    wp = sub.add_parser("worker", help="run a worker process")
    wp.add_argument("--db", required=True)
    wp.add_argument("--role", choices=["both", "main", "child"], default="both")
    wp.add_argument("--owner", default=None)
    wp.add_argument("--lease-seconds", type=float, default=15.0)
    wp.add_argument("--max-children", type=int, default=None)
    wp.add_argument("--poll", type=float, default=0.1)
    wp.add_argument("--idle-exit-after", type=float, default=None)
    wp.add_argument("--max-tasks", type=int, default=None)
    wp.add_argument("--quiet", action="store_true")
    wp.set_defaults(func=cmd_worker)

    sp = sub.add_parser("submit", help="submit a main check")
    sp.add_argument("--db", default="queue.db")
    sp.add_argument("--api", default=None, help="API base URL instead of --db")
    sp.add_argument("--check", required=True)
    sp.add_argument("--params", default=None, help="JSON object")
    sp.add_argument("--run-id", default=None)
    sp.add_argument("--max-children", type=int, default=None)
    sp.set_defaults(func=cmd_submit)

    for name, fn in (("status", cmd_status), ("result", cmd_result)):
        sp = sub.add_parser(name)
        sp.add_argument("run_id")
        sp.add_argument("--db", default="queue.db")
        sp.add_argument("--api", default=None)
        sp.add_argument("--json", action="store_true")
        sp.set_defaults(func=fn)

    cp = sub.add_parser("child", help="inspect one child check (any level)")
    cp.add_argument("child_id", type=int)
    cp.add_argument("--db", default="queue.db")
    cp.add_argument("--api", default=None)
    cp.set_defaults(func=cmd_child)

    dp = sub.add_parser("demo", help="run one main check end-to-end locally")
    dp.add_argument("--db", default="demo-queue.db")
    dp.add_argument("--fan", type=int, default=8)
    dp.add_argument("--batch", type=int, default=3)
    dp.add_argument("--lease-seconds", type=float, default=15.0)
    dp.add_argument("--max-children", type=int, default=2)
    dp.set_defaults(func=cmd_demo)
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
