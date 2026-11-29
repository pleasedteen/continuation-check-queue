"""队列的本地 HTTP 接口（只用标准库）。

提交方通过 HTTP 提交主检查、查进度、取结果；工作进程直接使用队列 API。
````
POST /runs                        {"check_name": "...", "params": {...}} -> 202
GET  /runs/{id}                   进度（含 batches / children 的放行状态）
GET  /runs/{id}/result            最终结果
GET  /runs?status=done            列表
GET  /runs/{id}/children          子检查及放行状态
GET  /children/{child_id}         某个子检查（任意层级）及其下级批次
POST /runs/{id}/cancel            取消
POST /children/{child_id}/cancel  取消某个子检查及其整棵下级子树
GET  /stats                       队列统计
POST /admin/slots                 {"limit": N} 调整全局子检查上限
````
工作进程直接使用 Python API（``release_queue.worker``）竞争领取；HTTP 接口
只面向提交方，不暴露领取/写结果，避免外部误操作。
"""

from __future__ import annotations

import json
import re
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional
from urllib.parse import parse_qs, urlparse

from .core import ConflictError, NotFoundError, Queue, QueueError


class Api:
    def __init__(self, queue: Queue):
        self.queue = queue
        self._routes = [
            ("GET", re.compile(r"^/healthz$"), self.health),
            ("GET", re.compile(r"^/stats$"), self.stats),
            ("GET", re.compile(r"^/runs$"), self.list_runs),
            ("POST", re.compile(r"^/runs$"), self.submit),
            ("GET", re.compile(r"^/runs/([^/]+)$"), self.get_run),
            ("GET", re.compile(r"^/runs/([^/]+)/result$"), self.get_result),
            ("GET", re.compile(r"^/runs/([^/]+)/children$"), self.get_children),
            ("POST", re.compile(r"^/runs/([^/]+)/cancel$"), self.cancel),
            ("GET", re.compile(r"^/children/([^/]+)$"), self.get_child),
            ("POST", re.compile(r"^/children/([^/]+)/cancel$"), self.cancel_child),
            ("POST", re.compile(r"^/admin/slots$"), self.set_slots),
        ]

    def dispatch(self, method: str, path: str, query: dict, body: dict):
        for m, rx, handler in self._routes:
            if m != method:
                continue
            match = rx.match(path)
            if not match:
                continue
            return handler(*match.groups(), query=query, body=body)
        raise NotFoundError(f"no route {method} {path}")

    # ------------------------------------------------------------------ 路由
    def health(self, *, query, body):
        return 200, {"ok": True}

    def stats(self, *, query, body):
        return 200, self.queue.stats()

    def list_runs(self, *, query, body):
        status = (query.get("status") or [None])[0]
        limit = int((query.get("limit") or ["100"])[0])
        return 200, {"runs": self.queue.list_runs(status=status, limit=limit)}

    def submit(self, *, query, body):
        if not isinstance(body, dict):
            raise ValueError("body must be a JSON object")
        check_name = body.get("check_name")
        if not check_name:
            raise ValueError("check_name is required")
        params = body.get("params") or {}
        if not isinstance(params, dict):
            raise ValueError("params must be a JSON object")
        run_id = self.queue.submit_run(
            check_name, params, run_id=body.get("run_id")
        )
        return 202, {"run_id": run_id, "status": "pending",
                     "status_url": f"/runs/{run_id}"}

    def get_run(self, run_id, *, query, body):
        return 200, self.queue.run_status(run_id)

    def get_result(self, run_id, *, query, body):
        return 200, self.queue.result(run_id)

    def get_children(self, run_id, *, query, body):
        st = self.queue.run_status(run_id)
        return 200, {
            "run_id": run_id,
            "status": st["status"],
            "inflight_children": st["inflight_children"],
            "max_inflight_children": st["max_inflight_children"],
            "children": st["children"],
        }

    def cancel(self, run_id, *, query, body):
        reason = (body or {}).get("reason") or "cancelled by api"
        return 200, self.queue.cancel_run(run_id, reason)

    def get_child(self, child_id, *, query, body):
        return 200, self.queue.child_status(int(child_id))

    def cancel_child(self, child_id, *, query, body):
        reason = (body or {}).get("reason") or "cancelled by api"
        return 200, self.queue.cancel_child(int(child_id), reason)

    def set_slots(self, *, query, body):
        limit = (body or {}).get("limit")
        if not isinstance(limit, int):
            raise ValueError("limit must be an integer")
        self.queue.set_max_inflight_children(limit)
        return 200, {"max_inflight_children": self.queue.max_inflight_children}


class Handler(BaseHTTPRequestHandler):
    server_version = "ReleaseQueue/1.0"
    api: Api = None  # 由 serve() 注入

    def log_message(self, fmt, *args):  # 降低噪声
        if getattr(self.server, "verbose", False):
            super().log_message(fmt, *args)

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        raw = self.rfile.read(length)
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"invalid JSON body: {exc}") from exc

    def _respond(self, method: str) -> None:
        parsed = urlparse(self.path)
        try:
            body = self._read_body()
            code, payload = self.api.dispatch(
                method, parsed.path, parse_qs(parsed.query), body
            )
        except NotFoundError as exc:
            code, payload = HTTPStatus.NOT_FOUND, {"error": "not_found",
                                                   "detail": str(exc)}
        except ConflictError as exc:
            code, payload = HTTPStatus.CONFLICT, {"error": "conflict",
                                                  "reason": exc.reason}
        except QueueError as exc:
            code, payload = HTTPStatus.BAD_REQUEST, {"error": "queue_error",
                                                     "detail": str(exc)}
        except ValueError as exc:
            code, payload = HTTPStatus.BAD_REQUEST, {"error": "bad_request",
                                                     "detail": str(exc)}
        except Exception as exc:  # pragma: no cover - 防御
            code, payload = HTTPStatus.INTERNAL_SERVER_ERROR, {
                "error": "internal", "detail": f"{type(exc).__name__}: {exc}"
            }
        raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(int(code))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        self._respond("GET")

    def do_POST(self):
        self._respond("POST")


class ApiServer:
    def __init__(self, queue: Queue, host: str = "127.0.0.1", port: int = 0,
                 verbose: bool = False):
        self.api = Api(queue)
        handler = type("BoundHandler", (Handler,), {"api": self.api})
        self.httpd = ThreadingHTTPServer((host, port), handler)
        self.httpd.daemon_threads = True
        self.httpd.verbose = verbose
        self.thread: Optional[threading.Thread] = None

    @property
    def base_url(self) -> str:
        host, port = self.httpd.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> "ApiServer":
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        return self

    def stop(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        if self.thread:
            self.thread.join(timeout=5)

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc_info):
        self.stop()


def serve(db_path: str, host: str = "127.0.0.1", port: int = 8765,
          *, lease_seconds: float = 15.0,
          max_inflight_children: Optional[int] = None,
          verbose: bool = False) -> None:
    queue = Queue(
        db_path,
        lease_seconds=lease_seconds,
        max_inflight_children=max_inflight_children,
    )
    server = ApiServer(queue, host, port, verbose=verbose)
    print(f"release-queue api listening on {server.base_url} (db={db_path})",
          flush=True)
    try:
        server.httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
        queue.close()
