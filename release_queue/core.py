"""可暂停、可续跑、带共享名额与租约接手的一次性任务队列（SQLite）。

为什么这样建模
==============

主检查（run）
    一个可暂停的脚本化状态机。工作进程领取它 -> 执行一段 -> 要么直接完成，
    要么“暂停”：交回续跑状态 + 一整批子检查。续跑结果齐全后由队列自动把它
    重新挂回执行位队列，工作进程带着 ``state`` 和本批子结果继续跑。

子检查（child）
    主检查在某轮暂停时提交的批处理项。所有批次共享一个全局名额上限
    ``max_inflight_children``。child 从被放行（admitted）到结果被接纳
    （accepted）之前都占名额，包括“待领取”和“租约过期后待接手”的阶段。
    名额按批次轮转补放，避免大批次饿死小批次。

租约与接手
    每个 run / child 都有单调递增的 ``lease_token``；主检查还有轮换的
    ``cursor`` 作为 opacity key。任何持有过期 token 的迟到结果都会被拒绝。
    领取本身也是一个短事务：在同一事务里先让所有过期租约失效，再挑可领项，
    因而两个进程不可能同时拿到同一项。

执行位（jobs）
    主检查暂停时必须“腾出执行位置”。jobs 是执行位令牌而不是检查本身：
    暂停时 running 令牌置为 done；带 ``run_check`` 的暂停会在同一个事务里
    插入新的 queued 令牌，但只有本批子检查最后一条结果被接纳时，run 才会被
    设为可领取（status=admitted）。这样每批结果只推进主检查一次。
"""

from __future__ import annotations

import contextlib
import json
import os
import secrets
import sqlite3
import threading
import time
from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Optional

SCHEMA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema.sql")

TERMINAL_RUN_STATUSES = frozenset({"done", "cancelled"})

DEFAULT_LEASE_SECONDS = 15.0
DEFAULT_MAX_INFLIGHT_CHILDREN = 4


class QueueError(Exception):
    """队列层面的可报告错误。"""


class NotFoundError(QueueError):
    pass


class ConflictError(QueueError):
    """非法迁移，或租约已过期 / 已被接手。``reason`` 细分原因。"""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class QueueStoppedError(QueueError):
    pass


class _Stale(Exception):
    def __init__(self, reason: str = "stale_lease"):
        super().__init__(reason)
        self.reason = reason


def _dumps(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    except (TypeError, ValueError) as exc:
        raise ConflictError(f"value is not JSON serialisable: {exc}") from exc


def _loads(raw: Optional[str], default: Any = None) -> Any:
    return default if raw is None else json.loads(raw)


def _iso(ts: Optional[float]) -> Optional[str]:
    if ts is None:
        return None
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


@dataclass
class Lease:
    owner: str
    token: int
    cursor: Optional[str]
    expires_at: float

    def as_dict(self) -> dict:
        return {
            "owner": self.owner,
            "token": self.token,
            "cursor": self.cursor,
            "expires_at": _iso(self.expires_at),
        }


@dataclass
class ClaimedRun:
    run_id: str
    check_name: str
    context: dict
    lease: Lease


@dataclass
class ClaimedChild:
    child_id: int
    name: str
    payload: Any
    lease: Lease


@dataclass
class PauseCommand:
    """主检查提交的一整批子检查。

    ``run_check=True`` 表示这批子检查全部接纳后自动续跑主检查，续跑时
    ``state`` 原样带回。
    """

    children: list
    state: Any = None
    run_check: bool = False


class Queue:
    """SQLite 上的一次性主任务 + 子任务队列；可多线程/多进程共享同一 db。"""

    def __init__(
        self,
        db_path: str,
        *,
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
        max_inflight_children: Optional[int] = None,
        clock=time.time,
    ):
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        if max_inflight_children is not None and max_inflight_children < 1:
            raise ValueError("max_inflight_children must be >= 1")
        self.db_path = db_path
        self.lease_seconds = float(lease_seconds)
        self._clock = clock
        self._stopped = False
        self._lock = threading.RLock()
        os.makedirs(os.path.dirname(os.path.abspath(db_path)) or ".", exist_ok=True)
        self._conn = sqlite3.connect(
            db_path, timeout=30.0, isolation_level=None, check_same_thread=False
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA synchronous = NORMAL")
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute("PRAGMA busy_timeout = 30000")
        with open(SCHEMA_PATH, "r", encoding="utf-8") as fh:
            self._conn.executescript(fh.read())
        self._configure(max_inflight_children)

    # ------------------------------------------------------------ 生命周期
    @property
    def now(self) -> float:
        return float(self._clock())

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        with contextlib.suppress(Exception):
            self._conn.close()

    def __enter__(self) -> "Queue":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def stop(self) -> None:
        """进程内停止接收写请求；模拟调度器被强制终止。持久数据不受影响。"""
        self._stopped = True

    @contextlib.contextmanager
    def _tx(self):
        with self._lock:
            if self._stopped:
                raise QueueStoppedError("queue is stopped")
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except BaseException:
                with contextlib.suppress(Exception):
                    self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    @contextlib.contextmanager
    def _read_tx(self):
        """短读事务，保证一次状态查询看到一致快照。"""
        with self._lock:
            self._conn.execute("BEGIN")
            try:
                yield self._conn
            finally:
                with contextlib.suppress(Exception):
                    self._conn.execute("COMMIT")

    def _configure(self, requested: Optional[int]) -> None:
        with self._tx() as c:
            row = c.execute(
                "SELECT value FROM meta WHERE key = 'max_inflight_children'"
            ).fetchone()
            if row is None:
                c.execute(
                    "INSERT INTO meta(key, value) VALUES ('max_inflight_children', ?)",
                    (str(int(requested or DEFAULT_MAX_INFLIGHT_CHILDREN)),),
                )
                return
            if requested is None:
                return  # 重启：沿用库里的配置
            admitted = self._inflight(c)
            if requested < admitted:
                raise ConflictError(
                    f"max_inflight_children={requested} is below current "
                    f"inflight count {admitted}; keeping {row['value']}"
                )
            c.execute(
                "UPDATE meta SET value = ? WHERE key = 'max_inflight_children'",
                (str(int(requested)),),
            )

    def _inflight(self, c: sqlite3.Connection) -> int:
        return int(
            c.execute(
                "SELECT COUNT(*) AS n FROM children "
                "WHERE status IN ('admitted', 'claimed')"
            ).fetchone()["n"]
        )

    def _limit(self, c: sqlite3.Connection) -> int:
        return int(
            c.execute(
                "SELECT value FROM meta WHERE key = 'max_inflight_children'"
            ).fetchone()["value"]
        )

    @property
    def max_inflight_children(self) -> int:
        with self._read_tx() as c:
            return self._limit(c)

    def set_max_inflight_children(self, limit: int) -> int:
        if limit < 1:
            raise ValueError("limit must be >= 1")
        with self._tx() as c:
            admitted = self._inflight(c)
            if limit < admitted:
                raise ConflictError(
                    f"limit {limit} would be below current inflight count {admitted}"
                )
            c.execute(
                "UPDATE meta SET value = ? WHERE key = 'max_inflight_children'",
                (str(int(limit)),),
            )
            self._admit(c, self.now)
        return limit

    def register_process(self, owner: str, pid: Optional[int] = None) -> None:
        with self._tx() as c:
            c.execute(
                "INSERT INTO meta(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (f"pid:{owner}", str(pid if pid is not None else os.getpid())),
            )

    def unregister_process(self, owner: str) -> None:
        with self._tx() as c:
            c.execute("DELETE FROM meta WHERE key = ?", (f"pid:{owner}",))

    # ------------------------------------------------------------- 提交/查询
    def submit_run(
        self,
        check_name: str,
        params: Optional[Mapping[str, Any]] = None,
        *,
        run_id: Optional[str] = None,
    ) -> str:
        if not check_name:
            raise ValueError("check_name is required")
        params_json = _dumps(dict(params or {}))
        run_id = run_id or "run-" + secrets.token_hex(8)
        now = self.now
        with self._tx() as c:
            try:
                c.execute(
                    "INSERT INTO runs(id, check_name, params_json, status, cursor, "
                    "created_at, updated_at) VALUES (?, ?, ?, 'pending', ?, ?, ?)",
                    (run_id, check_name, params_json, secrets.token_hex(8), now, now),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(f"run id already exists: {run_id}") from exc
            c.execute(
                "INSERT INTO jobs(run_id, status) VALUES (?, 'queued')", (run_id,)
            )
        return run_id

    def _run_row(self, run_id: str) -> sqlite3.Row:
        run = self._conn.execute(
            "SELECT * FROM runs WHERE id = ?", (run_id,)
        ).fetchone()
        if run is None:
            raise NotFoundError(f"run {run_id} not found")
        return run

    def run_status(self, run_id: str) -> dict:
        with self._read_tx():
            run = self._run_row(run_id)
            batches: dict[int, dict] = {}
            for b in self._conn.execute(
                "SELECT batch_no, COUNT(*) AS total, "
                "SUM(status IN ('accepted','done')) AS completed "
                "FROM children WHERE run_id = ? GROUP BY batch_no ORDER BY batch_no",
                (run_id,),
            ):
                batches[b["batch_no"]] = {
                    "batch_no": b["batch_no"],
                    "total": b["total"],
                    "completed": int(b["completed"] or 0),
                    "waiting_for_slot": 0,
                    "admitted_or_claimed": 0,
                }
            children = []
            for ch in self._conn.execute(
                "SELECT * FROM children WHERE run_id = ? ORDER BY batch_no, idx",
                (run_id,),
            ):
                b = batches.get(ch["batch_no"])
                if b is not None:
                    if ch["status"] == "waiting":
                        b["waiting_for_slot"] += 1
                    elif ch["status"] in ("admitted", "claimed"):
                        b["admitted_or_claimed"] += 1
                children.append(
                    {
                        "id": ch["id"],
                        "batch_no": ch["batch_no"],
                        "idx": ch["idx"],
                        "name": ch["name"],
                        "payload": _loads(ch["payload_json"]),
                        "status": ch["status"],
                        # 提交方视角：已放行 / 还在等名额
                        "admitted": ch["status"]
                        in ("admitted", "claimed", "accepted", "done"),
                        "waiting_for_slot": ch["status"] == "waiting",
                        "result": _loads(ch["result_json"]),
                        "error": ch["error"],
                        "admitted_at": _iso(ch["admitted_at"]),
                        "finished_at": _iso(ch["finished_at"]),
                    }
                )
            leases = []
            for j in self._conn.execute(
                "SELECT * FROM jobs WHERE run_id = ? ORDER BY id", (run_id,)
            ):
                leases.append(
                    {
                        "id": j["id"],
                        "owner": j["owner"],
                        "status": j["status"],
                        "claimed_at": _iso(j["claimed_at"]),
                        "completed_at": _iso(j["completed_at"]),
                    }
                )
            lease = None
            if run["lease_owner"] is not None:
                lease = {
                    "owner": run["lease_owner"],
                    "token": run["lease_token"],
                    "expires_at": _iso(run["lease_expires_at"]),
                }
            return {
                "run_id": run["id"],
                "check_name": run["check_name"],
                "params": _loads(run["params_json"], {}),
                "status": run["status"],
                "result": _loads(run["result_json"]),
                "error": run["error"],
                "state": _loads(run["state_json"]),
                "has_saved_state": run["state_json"] is not None,
                "lease": lease,
                "max_inflight_children": self._limit(self._conn),
                "inflight_children": self._inflight(self._conn),
                "batches": list(batches.values()),
                "children": children,
                "executions": leases,
                "created_at": _iso(run["created_at"]),
                "updated_at": _iso(run["updated_at"]),
                "finished_at": _iso(run["finished_at"]),
            }

    def result(self, run_id: str) -> dict:
        with self._read_tx():
            run = self._run_row(run_id)
            return {
                "run_id": run_id,
                "status": run["status"],
                "result": _loads(run["result_json"]),
                "error": run["error"],
                "finished_at": _iso(run["finished_at"]),
            }

    def list_runs(self, status: Optional[str] = None, limit: int = 100) -> list:
        with self._read_tx() as c:
            return self._list_runs(c, status, limit)

    def _list_runs(self, c: sqlite3.Connection, status: Optional[str], limit: int) -> list:
        sql = "SELECT id, check_name, status, created_at FROM runs"
        args: list = []
        if status:
            sql += " WHERE status = ?"
            args.append(status)
        sql += " ORDER BY created_at DESC, id LIMIT ?"
        args.append(int(limit))
        return [
            {
                "run_id": r["id"],
                "check_name": r["check_name"],
                "status": r["status"],
                "created_at": _iso(r["created_at"]),
            }
            for r in c.execute(sql, args)
        ]

    def stats(self) -> dict:
        with self._read_tx():
            return self._stats(self._conn)

    def _stats(self, c: sqlite3.Connection) -> dict:
        return {
            "max_inflight_children": self._limit(c),
            "inflight_children": self._inflight(c),
            "runs": {
                r["status"]: r["n"]
                for r in c.execute(
                    "SELECT status, COUNT(*) AS n FROM runs GROUP BY status"
                )
            },
            "children": {
                r["status"]: r["n"]
                for r in c.execute(
                    "SELECT status, COUNT(*) AS n FROM children GROUP BY status"
                )
            },
            "queued_executions": c.execute(
                "SELECT COUNT(*) AS n FROM jobs WHERE status = 'queued'"
            ).fetchone()["n"],
            "running_executions": c.execute(
                "SELECT COUNT(*) AS n FROM jobs WHERE status = 'running'"
            ).fetchone()["n"],
        }

    # ------------------------------------------------------------- 名额放行
    def _admit(self, c: sqlite3.Connection, now: float) -> int:
        """补放 waiting 子检查，最多补到全局限额。

        批次间轮转：先统计每个批次“已经获得过名额的数量”，每次从该数量
        最小、且仍有 waiting 的批次里取入队最早的一项。大批次还有几百项在等
        时，另一个在等的小批次也能先拿到名额，不会被饿死。
        """
        free = max(0, self._limit(c) - self._inflight(c))
        if free == 0:
            return 0
        batches = []
        for r in c.execute(
            "SELECT run_id, batch_no, "
            "SUM(status IN ('admitted','claimed','accepted','done')) AS served, "
            "MIN(CASE WHEN status = 'waiting' THEN seq END) AS head "
            "FROM children GROUP BY run_id, batch_no"
        ):
            if r["head"] is not None:
                batches.append([int(r["served"] or 0), r["head"], r["run_id"],
                                r["batch_no"]])
        admitted = 0
        while free > 0 and batches:
            batches.sort()
            served, head, run_id, batch_no = batches[0]
            c.execute(
                "UPDATE children SET status = 'admitted', admitted_at = ?, "
                "lease_owner = NULL, lease_token = lease_token + 1, "
                "lease_expires_at = NULL "
                "WHERE run_id = ? AND batch_no = ? AND seq = ? "
                "AND status = 'waiting'",
                (now, run_id, batch_no, head),
            )
            admitted += 1
            free -= 1
            next_head = c.execute(
                "SELECT MIN(seq) FROM children WHERE run_id = ? AND batch_no = ? "
                "AND status = 'waiting' AND seq > ?",
                (run_id, batch_no, head),
            ).fetchone()[0]
            if next_head is None:
                batches.pop(0)
            else:
                batches[0] = [served + 1, next_head, run_id, batch_no]
        return admitted

    def admit_waiting_children(self) -> int:
        with self._tx() as c:
            return self._admit(c, self.now)

    # --------------------------------------------------------------- 领取
    def claim_run(self, owner: str) -> Optional[ClaimedRun]:
        """领取一个主检查执行位（初次运行或某批子检查齐全后的续跑）。"""
        now = self.now
        expires = now + self.lease_seconds
        with self._tx() as c:
            self._reap_locked(c, now)
            self._admit(c, now)
            row = c.execute(
                "SELECT r.*, j.id AS execution_id FROM runs r "
                "JOIN jobs j ON j.run_id = r.id AND j.status = 'queued' "
                "WHERE r.status IN ('pending','admitted','running') "
                "AND (r.lease_owner IS NULL OR r.lease_expires_at IS NULL "
                "     OR r.lease_expires_at <= ?) "
                "ORDER BY r.created_at, r.id, j.id LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                return None
            token = int(row["lease_token"]) + 1
            cursor = secrets.token_hex(8)
            c.execute(
                "UPDATE runs SET status = 'running', lease_owner = ?, "
                "lease_token = ?, cursor = ?, lease_expires_at = ?, updated_at = ? "
                "WHERE id = ?",
                (owner, token, cursor, expires, now, row["id"]),
            )
            c.execute(
                "UPDATE jobs SET status = 'running', owner = ?, claimed_at = ?, "
                "lease_token = ?, lease_expires_at = ? WHERE id = ?",
                (owner, now, token, expires, row["execution_id"]),
            )
            context = self._context(c, row, token, cursor)
        return ClaimedRun(
            run_id=row["id"],
            check_name=row["check_name"],
            context=context,
            lease=Lease(owner, token, cursor, expires),
        )

    def claim_child(self, owner: str) -> Optional[ClaimedChild]:
        """领取一个已放行的子检查；过期未完成的租约直接转为可接手。"""
        now = self.now
        expires = now + self.lease_seconds
        with self._tx() as c:
            self._reap_locked(c, now)
            self._admit(c, now)
            row = c.execute(
                "SELECT * FROM children WHERE status IN ('admitted','claimed') "
                "AND (lease_owner IS NULL OR lease_expires_at IS NULL "
                "     OR lease_expires_at <= ?) "
                "ORDER BY seq, id LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                return None
            token = int(row["lease_token"]) + 1
            c.execute(
                "UPDATE children SET status = 'claimed', lease_owner = ?, "
                "lease_token = ?, lease_expires_at = ? WHERE id = ?",
                (owner, token, expires, row["id"]),
            )
            payload = _loads(row["payload_json"])
        return ClaimedChild(row["id"], row["name"], payload,
                            Lease(owner, token, None, expires))

    claim_job = claim_run
    claim_subcheck = claim_child

    # --------------------------------------------------------------- 续租
    def renew_run_lease(self, run_id: str, owner: str, token: int) -> dict:
        now = self.now
        expires = now + self.lease_seconds
        with self._tx() as c:
            run = self._run_row_locked(c, run_id)
            self._check_run_lease(run, owner, token, now)
            if run["status"] != "running":
                raise ConflictError(f"run {run_id} is {run['status']}")
            c.execute(
                "UPDATE runs SET lease_expires_at = ?, updated_at = ? WHERE id = ?",
                (expires, now, run_id),
            )
            c.execute(
                "UPDATE jobs SET lease_expires_at = ? WHERE run_id = ? "
                "AND status = 'running' AND lease_token = ?",
                (expires, run_id, token),
            )
        return {"expires_at": expires, "expires_at_iso": _iso(expires)}

    def renew_child_lease(self, child_id: int, owner: str, token: int) -> dict:
        now = self.now
        expires = now + self.lease_seconds
        with self._tx() as c:
            ch = c.execute(
                "SELECT * FROM children WHERE id = ?", (child_id,)
            ).fetchone()
            if ch is None:
                raise NotFoundError(f"child {child_id} not found")
            self._check_child_lease(ch, owner, token, now)
            if ch["status"] != "claimed":
                raise ConflictError(f"child {child_id} is {ch['status']}")
            c.execute(
                "UPDATE children SET lease_expires_at = ? WHERE id = ?",
                (expires, child_id),
            )
        return {"expires_at": expires, "expires_at_iso": _iso(expires)}

    # ------------------------------------------------------------- 暂停/续跑
    def pause_run(
        self, run_id: str, owner: str, token: int, command: PauseCommand
    ) -> dict:
        """把主检查置为 paused 并整批登记子检查（唯一入队入口）。

        整批子检查、续跑状态与 ``run_check`` 标记在同一事务中生效，要么全部
        生效、要么全部不生效。需要持有该 run 的有效租约，且没有未完成子批。
        """
        if not isinstance(command, PauseCommand):
            raise TypeError("command must be PauseCommand")
        now = self.now
        with self._tx() as c:
            run = self._run_row_locked(c, run_id)
            self._check_run_lease(run, owner, token, now)
            if run["status"] != "running":
                raise ConflictError(f"run {run_id} is not running (is {run['status']})")
            if self._open_batches(c, run_id):
                raise ConflictError(f"run {run_id} still has an unfinished batch")
            batch_no = self._next_batch_no(c, run_id)
            children = self._normalise_children(command.children)
            if children:
                self._insert_batch(c, run_id, batch_no, children)
            c.execute(
                "UPDATE runs SET status = 'paused', state_json = ?, "
                "lease_owner = NULL, lease_expires_at = NULL, updated_at = ? "
                "WHERE id = ?",
                (_dumps(command.state), now, run_id),
            )
            # 腾出执行位；续跑令牌与子批一起入队，但 run 要等本批齐全才可领。
            c.execute(
                "UPDATE jobs SET status = 'done', completed_at = ? "
                "WHERE run_id = ? AND status = 'running'",
                (now, run_id),
            )
            if command.run_check:
                c.execute(
                    "INSERT INTO jobs(run_id, status) VALUES (?, 'queued')",
                    (run_id,),
                )
            if command.run_check and not children:
                # 空批次 = 只交出执行位、立即续跑（例如主动让出 CPU）
                c.execute(
                    "UPDATE runs SET status = 'admitted', updated_at = ? "
                    "WHERE id = ?",
                    (now, run_id),
                )
            self._admit(c, now)
            open_batches = self._open_batches(c, run_id)
        return {
            "run_id": run_id,
            "status": "paused",
            "batch_no": batch_no if children else None,
            "children_queued": len(children),
            "run_check": bool(command.run_check),
            "open_batches": open_batches,
        }

    def _normalise_children(self, children: Iterable[Any]) -> list:
        result = []
        for i, ch in enumerate(children):
            if isinstance(ch, Mapping):
                name, payload = ch.get("name"), ch.get("payload")
            elif isinstance(ch, (tuple, list)) and len(ch) == 2:
                name, payload = ch
            elif isinstance(ch, str):
                name, payload = ch, None
            else:
                raise ValueError(
                    f"child #{i} must be {{name, payload}}, (name, payload) or a name"
                )
            if not name or not isinstance(name, str):
                raise ValueError(f"child #{i} has no valid name")
            result.append((name, payload))
        return result

    def _next_batch_no(self, c: sqlite3.Connection, run_id: str) -> int:
        return int(
            c.execute(
                "SELECT COALESCE(MAX(batch_no), 0) FROM children WHERE run_id = ?",
                (run_id,),
            ).fetchone()[0]
        ) + 1

    def _insert_batch(self, c, run_id: str, batch_no: int, children: list) -> None:
        seq = int(
            c.execute("SELECT COALESCE(MAX(seq), 0) FROM children").fetchone()[0]
        )
        for idx, (name, payload) in enumerate(children):
            seq += 1
            c.execute(
                "INSERT INTO children(run_id, batch_no, idx, seq, name, "
                "payload_json, status) VALUES (?, ?, ?, ?, ?, ?, 'waiting')",
                (run_id, batch_no, idx, seq, name, _dumps(payload)),
            )

    @staticmethod
    def _open_batches(c: sqlite3.Connection, run_id: str) -> list:
        return [
            r[0]
            for r in c.execute(
                "SELECT DISTINCT batch_no FROM children WHERE run_id = ? "
                "AND status IN ('waiting','admitted','claimed') ORDER BY batch_no",
                (run_id,),
            )
        ]

    def resume_run(self, run_id: str) -> dict:
        """手动把已暂停、且没有未完成子批的主检查挂回执行位队列。

        正常流程由“本批最后一条子结果被接纳”自动完成；此接口用于
        ``run_check=False`` 的暂存式暂停，或人工干预。
        """
        now = self.now
        with self._tx() as c:
            run = self._run_row_locked(c, run_id)
            if run["status"] != "paused":
                raise ConflictError(f"run {run_id} is {run['status']}")
            if self._open_batches(c, run_id):
                raise ConflictError(f"run {run_id} still has an unfinished batch")
            c.execute(
                "UPDATE runs SET status = 'admitted', updated_at = ? WHERE id = ?",
                (now, run_id),
            )
            if c.execute(
                "SELECT 1 FROM jobs WHERE run_id = ? AND status = 'queued'",
                (run_id,),
            ).fetchone() is None:
                c.execute(
                    "INSERT INTO jobs(run_id, status) VALUES (?, 'queued')",
                    (run_id,),
                )
        return {"run_id": run_id, "status": "admitted"}

    def cancel_run(self, run_id: str, reason: str = "cancelled by operator") -> dict:
        now = self.now
        with self._tx() as c:
            run = self._run_row_locked(c, run_id)
            if run["status"] in TERMINAL_RUN_STATUSES:
                raise ConflictError(f"run {run_id} is {run['status']}")
            c.execute(
                "UPDATE runs SET status = 'cancelled', error = ?, lease_owner = NULL, "
                "lease_expires_at = NULL, updated_at = ?, finished_at = ? "
                "WHERE id = ?",
                (reason, now, now, run_id),
            )
            c.execute(
                "UPDATE jobs SET status = 'done', completed_at = ?, error = ? "
                "WHERE run_id = ? AND status IN ('queued','running')",
                (now, reason, run_id),
            )
            c.execute(
                "UPDATE children SET status = 'cancelled', finished_at = ? "
                "WHERE run_id = ? AND status IN ('waiting','admitted','claimed')",
                (now, run_id),
            )
            self._admit(c, now)
        return {"run_id": run_id, "status": "cancelled"}

    # ------------------------------------------------------------- 结果接纳
    def complete_run(
        self, run_id: str, owner: str, token: int, *, result: Any = None,
        error: Optional[str] = None,
    ) -> dict:
        now = self.now
        with self._tx() as c:
            run = self._run_row_locked(c, run_id)
            self._check_run_lease(run, owner, token, now)
            if run["status"] != "running":
                raise ConflictError(f"run {run_id} is {run['status']}")
            if self._open_batches(c, run_id):
                raise ConflictError(f"run {run_id} still has an unfinished batch")
            status = "done" if error is None else "cancelled"
            c.execute(
                "UPDATE runs SET status = ?, result_json = ?, error = ?, "
                "lease_owner = NULL, lease_expires_at = NULL, updated_at = ?, "
                "finished_at = ? WHERE id = ?",
                (status, _dumps(result), error, now, now, run_id),
            )
            c.execute(
                "UPDATE jobs SET status = 'done', completed_at = ?, error = ? "
                "WHERE run_id = ? AND status = 'running'",
                (now, error, run_id),
            )
        return self.run_status(run_id)

    def fail_run(self, run_id: str, owner: str, token: int, error: str) -> dict:
        return self.complete_run(run_id, owner, token, result=None, error=error)

    def submit_child_result(
        self, child_id: int, owner: str, token: int, *, result: Any = None,
        error: Optional[str] = None,
    ) -> dict:
        """接纳一个子检查结果；若是整批最后一条，在同一事务里推进主检查一次。"""
        now = self.now
        resume = False
        with self._tx() as c:
            ch = c.execute(
                "SELECT * FROM children WHERE id = ?", (child_id,)
            ).fetchone()
            if ch is None:
                raise NotFoundError(f"child {child_id} not found")
            run = self._run_row_locked(c, ch["run_id"])
            if ch["status"] in ("accepted", "done"):
                raise ConflictError(f"child {child_id} already accepted")
            if ch["status"] == "waiting":
                raise ConflictError(f"child {child_id} has not been admitted yet")
            if ch["status"] == "cancelled":
                raise ConflictError(f"child {child_id} is cancelled")
            # 先校验租约：旧进程/过期租约一律 stale_lease，即使 run 已终态
            self._check_child_lease(ch, owner, token, now)
            if run["status"] in TERMINAL_RUN_STATUSES:
                raise ConflictError(f"run {ch['run_id']} is {run['status']}")
            c.execute(
                "UPDATE children SET status = 'accepted', result_json = ?, "
                "error = ?, lease_owner = NULL, lease_expires_at = NULL, "
                "finished_at = ? WHERE id = ?",
                (_dumps(result), error, now, child_id),
            )
            # 名额立即释放，并在同一事务里补放给仍在等待的其它批次
            self._admit(c, now)
            pending = c.execute(
                "SELECT COUNT(*) FROM children WHERE run_id = ? AND batch_no = ? "
                "AND status != 'accepted'",
                (run["id"], ch["batch_no"]),
            ).fetchone()[0]
            if pending == 0:
                c.execute(
                    "UPDATE children SET status = 'done' WHERE run_id = ? "
                    "AND batch_no = ?",
                    (run["id"], ch["batch_no"]),
                )
                queued = c.execute(
                    "SELECT id FROM jobs WHERE run_id = ? AND status = 'queued'",
                    (run["id"],),
                ).fetchone()
                if queued is not None:
                    # 每批结果只推进主检查一次：最后一条结果接纳时才挂回队列
                    cur = c.execute(
                        "UPDATE runs SET status = 'admitted', lease_owner = NULL, "
                        "lease_expires_at = NULL, updated_at = ? "
                        "WHERE id = ? AND status = 'paused'",
                        (now, run["id"]),
                    )
                    resume = cur.rowcount == 1
        return {
            "child_id": child_id,
            "status": "accepted",
            "batch_no": ch["batch_no"],
            "batch_complete": pending == 0,
            "main_run_requeued": resume,
        }

    # ------------------------------------------------------------- 内部工具
    def _run_row_locked(self, c: sqlite3.Connection, run_id: str) -> sqlite3.Row:
        run = c.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        if run is None:
            raise NotFoundError(f"run {run_id} not found")
        return run

    def _check_run_lease(self, run, owner: str, token: int, now: float) -> None:
        if (
            run["lease_owner"] is None
            or run["lease_expires_at"] is None
            or run["lease_expires_at"] <= now
            or run["lease_owner"] != owner
            or int(run["lease_token"]) != int(token)
        ):
            raise _Stale("stale_lease")

    def _check_child_lease(self, ch, owner: str, token: int, now: float) -> None:
        if (
            ch["lease_owner"] is None
            or ch["lease_expires_at"] is None
            or ch["lease_expires_at"] <= now
            or ch["lease_owner"] != owner
            or int(ch["lease_token"]) != int(token)
        ):
            raise _Stale("stale_lease")

    def _context(self, c: sqlite3.Connection, run, token: int, cursor: str) -> dict:
        batches = [
            {"batch_no": r[0], "total": r[1]}
            for r in c.execute(
                "SELECT batch_no, COUNT(*) FROM children WHERE run_id = ? "
                "GROUP BY batch_no ORDER BY batch_no",
                (run["id"],),
            )
        ]
        # 最近一批已经全部被接纳的子检查结果，随续跑状态一起交回主检查。
        last_batch_no = c.execute(
            "SELECT MAX(batch_no) FROM children WHERE run_id = ? "
            "AND status IN ('accepted','done')",
            (run["id"],),
        ).fetchone()[0]
        last_batch_results = []
        if last_batch_no is not None:
            last_batch_results = [
                {
                    "child_id": r["id"],
                    "idx": r["idx"],
                    "name": r["name"],
                    "payload": _loads(r["payload_json"]),
                    "result": _loads(r["result_json"]),
                    "error": r["error"],
                }
                for r in c.execute(
                    "SELECT * FROM children WHERE run_id = ? AND batch_no = ? "
                    "ORDER BY idx",
                    (run["id"], last_batch_no),
                )
            ]
        return {
            "run_id": run["id"],
            "check_name": run["check_name"],
            "params": _loads(run["params_json"], {}),
            "state": _loads(run["state_json"]),
            "batches": batches,
            "last_batch_no": last_batch_no,
            "last_batch_results": last_batch_results,
            "lease": {"owner": None, "token": token, "cursor": cursor},
        }

    # ------------------------------------------------------------- 过期接手
    def _reap_locked(self, c: sqlite3.Connection, now: float) -> None:
        """让所有过期租约失效。领取事务内调用，保证接手是原子的。

        主检查的租约过期时：
          * 若它还有未完成的子批 -> 降为 paused，等最后一条子结果挂回队列；
          * 否则 -> 直接回到 admitted 并可被重新领取（新 token/cursor）。
        任意迟到的旧 owner 请求都会因 token/cursor 不匹配而被拒绝。
        """
        for run in c.execute(
            "SELECT * FROM runs WHERE lease_owner IS NOT NULL "
            "AND lease_expires_at IS NOT NULL AND lease_expires_at <= ? "
            "AND status IN ('pending','admitted','running')",
            (now,),
        ).fetchall():
            c.execute(
                "UPDATE jobs SET status = 'done', completed_at = ?, error = ? "
                "WHERE run_id = ? AND status = 'running'",
                (now, "lease expired", run["id"]),
            )
            if self._open_batches(c, run["id"]):
                c.execute(
                    "UPDATE runs SET status = 'paused', lease_owner = NULL, "
                    "lease_expires_at = NULL, cursor = ?, updated_at = ? "
                    "WHERE id = ?",
                    (secrets.token_hex(8), now, run["id"]),
                )
                if c.execute(
                    "SELECT 1 FROM jobs WHERE run_id = ? AND status = 'queued'",
                    (run["id"],),
                ).fetchone() is None:
                    c.execute(
                        "INSERT INTO jobs(run_id, status) VALUES (?, 'queued')",
                        (run["id"],),
                    )
            else:
                c.execute(
                    "UPDATE runs SET status = 'admitted', lease_owner = NULL, "
                    "lease_expires_at = NULL, cursor = ?, updated_at = ? "
                    "WHERE id = ?",
                    (secrets.token_hex(8), now, run["id"]),
                )
                if c.execute(
                    "SELECT 1 FROM jobs WHERE run_id = ? AND status = 'queued'",
                    (run["id"],),
                ).fetchone() is None:
                    c.execute(
                        "INSERT INTO jobs(run_id, status) VALUES (?, 'queued')",
                        (run["id"],),
                    )
        c.execute(
            "UPDATE children SET status = 'admitted', lease_owner = NULL, "
            "lease_token = lease_token + 1, lease_expires_at = NULL "
            "WHERE status = 'claimed' "
            "AND (lease_expires_at IS NULL OR lease_expires_at <= ?)",
            (now,),
        )

    def reap_expired(self) -> dict:
        now = self.now
        with self._tx() as c:
            n = c.execute(
                "SELECT COUNT(*) FROM runs WHERE lease_owner IS NOT NULL "
                "AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?",
                (now,),
            ).fetchone()[0]
            reclaimed = c.execute(
                "SELECT COUNT(*) FROM children WHERE status = 'claimed' "
                "AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?",
                (now,),
            ).fetchone()[0]
            self._reap_locked(c, now)
            admitted = self._admit(c, now)
        return {
            "runs_reaped": n,
            "children_reclaimed": reclaimed,
            "children_admitted": admitted,
        }

    # ------------------------------------------------------------- 调试快照
    def snapshot(self) -> dict:
        with self._read_tx():
            run_ids = [
                r["id"]
                for r in self._conn.execute(
                    "SELECT id FROM runs ORDER BY created_at, id"
                )
            ]
        return {
            "stats": self.stats(),
            "runs": [self.run_status(rid) for rid in run_ids],
        }


def _wrap(fn):
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except _Stale as exc:
            raise ConflictError(exc.reason) from None

    wrapper.__name__ = fn.__name__
    wrapper.__doc__ = fn.__doc__
    return wrapper


Queue.pause_run = _wrap(Queue.pause_run)
Queue.complete_run = _wrap(Queue.complete_run)
Queue.fail_run = _wrap(Queue.fail_run)
Queue.submit_child_result = _wrap(Queue.submit_child_result)
Queue.renew_run_lease = _wrap(Queue.renew_run_lease)
Queue.renew_child_lease = _wrap(Queue.renew_child_lease)
