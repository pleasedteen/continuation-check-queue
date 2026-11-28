# 发布前检查队列（release_queue）

单机、持久化的任务队列，用来跑发布前检查。只依赖 Python 3.10+ 标准库与
SQLite，无需安装任何第三方包。

- **提交方**通过 HTTP 接口提交主检查、查询进度、取最终结果。
- **多个独立工作进程**竞争领取并执行检查；租约有效期内同一任务只有一个
  持有者。
- 主检查跑到一半可以**交回续跑状态 + 一整批子检查并暂停**，腾出执行位置；
  本批结果齐全后，带着保存的状态和本批结果自动继续，也可以再交一批。
- 所有批次共享一个**可配置的子检查名额上限**；名额按批次轮转，大批次不会
  饿死小批次。

---

## 快速开始

```bash
cd /workspace

# 1) 启动 HTTP 接口（提交方用）
python3 -m release_queue serve --db queue.db --port 8765 --lease-seconds 15 --max-children 4

# 2) 启动工作进程（可开多个终端/多台进程；单进程也能跑完整个流程）
python3 -m release_queue worker --db queue.db --role both --lease-seconds 15

# 3) 提交一个主检查：把 20 个依赖项分 5 个一批地跑
python3 -m release_queue submit --api http://127.0.0.1:8765 \
    --check fanout --params '{"fan": 20, "batch_size": 5}'

# 4) 查进度（能看到每批里哪些已放行、哪些在等名额）
python3 -m release_queue status --api http://127.0.0.1:8765 <run_id>

# 5) 取最终结果
python3 -m release_queue result --api http://127.0.0.1:8765 <run_id>
```

不启动 HTTP 也可以直接用数据库：

```bash
python3 -m release_queue submit --db queue.db --check fanout --params '{"fan": 8}'
python3 -m release_queue worker --db queue.db --max-children 2 --idle-exit-after 2
python3 -m release_queue result --db queue.db <run_id>
```

只用一个进程、一次只做一项也能跑完：

```bash
python3 -m release_queue worker --db queue.db --max-tasks 1   # 反复执行即可
```

一键本地演示（不需要后台进程）：

```bash
python3 -m release_queue demo --db demo.db --fan 7 --batch 3 --max-children 2
```

## 测试

```bash
python3 tests/run_tests.py
```

一条命令，约 3 秒（硬预算 80 秒），覆盖：多轮暂停/续跑（单工作进程、
一次一项）、共享名额上限与批次轮转、租约续期与过期接手、真实进程
`SIGKILL` 后重启恢复、每批结果只推进主检查一次、HTTP 接口。

---

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/runs` | 提交主检查 `{"check_name": "...", "params": {...}}`，返回 `202 {"run_id": ...}` |
| `GET` | `/runs/{id}` | 进度：状态、批次、每个子检查的 `status` / `admitted` / `waiting_for_slot` |
| `GET` | `/runs/{id}/result` | 最终结果（`status=done` 时可用） |
| `GET` | `/runs/{id}/children` | 只列子检查的放行状态与全局名额占用 |
| `GET` | `/runs?status=done&limit=20` | run 列表 |
| `POST` | `/runs/{id}/cancel` | 取消 |
| `GET` | `/stats` | 队列统计（含 `inflight_children` / 上限） |
| `POST` | `/admin/slots` | 调整全局子检查上限 `{"limit": N}`（不能低于当前占用） |

`GET /runs/{id}` 的 `children[]` 里：

- `status`：`waiting`（等名额）→ `admitted`（已放行）→ `claimed`（执行中）
  → `accepted`（结果已接纳）→ `done`（整批归档）。
- `admitted`：是否已经放行（含后续状态）。
- `waiting_for_slot`：是否还在等名额。
- 每个 batch 另有 `waiting_for_slot` / `admitted_or_claimed` / `completed` 计数。

## Python 接口（工作进程/嵌入）

```python
from release_queue import Queue, PauseCommand, Worker

q = Queue("queue.db", lease_seconds=15, max_inflight_children=4)
run_id = q.submit_run("fanout", {"fan": 20, "batch_size": 5})

claimed = q.claim_run("worker-1")
if claimed:
    # 执行主检查（claimed.context 含 state / last_batch_results / params）
    q.pause_run(run_id, "worker-1", claimed.lease.token,
                PauseCommand(children=[...], state={...}, run_check=True))
child = q.claim_child("worker-1")
if child:
    q.submit_child_result(child.child_id, "worker-1", child.lease.token, result={...})
```

也提供了 `Worker` 类（`python3 -m release_queue worker` 用的就是它），
内置模拟检查见 `release_queue/checks.py`。

## 语义与不变量

- **执行位**：`jobs` 表是主检查的执行位令牌。主检查暂停即归还执行位；带
  `run_check=True` 的暂停会把续跑令牌同时入队，但只有本批最后一条子结果
  被接纳时主检查才真正可领取 —— 每批结果只推进主检查一次。
- **原子暂停**：续跑状态 `state`、整批子检查、续跑意图在同一
  `BEGIN IMMEDIATE` 事务中写入，要么全部生效要么全部不生效。
- **名额**：`waiting` 不占名额；`admitted` 和 `claimed` 占名额。名额在结果
  被接纳的同一事务里释放并补放给其它批次（按“该批次已获得名额数”轮转，
  同级按入队序号）。上限为 1 时大批次与小批次会交替获得名额。
- **租约**：每次领取分配新的单调递增 `lease_token`；主检查另有轮换
  `cursor`。租约可续期；过期后新所有者领取，旧所有者的任何迟到提交都会
  以 `stale_lease` 被拒绝（HTTP 409）。
- **崩溃恢复**：所有状态在 SQLite（WAL）里。进程被强杀后，过期的主检查
  回到可领取；过期未完成的子检查回到 `admitted` 等待接手；已接纳子结果
  原样保留。用同一 db 重启工作进程即可续跑。
- **单批次约束**：一个主检查同时只有一批 `waiting/admitted/claimed` 子检查；
  未完成时不能再暂停交新批（`409`）。`run_check=False` 的批次完成后主检查
  停留在 `paused`，可用 `q.resume_run(run_id)` 或 HTTP 之外的人工方式挂回。

## 文件结构

```
release_queue/
  schema.sql    SQLite 表与索引
  core.py       队列核心（状态机、名额、租约、接纳、恢复）
  checks.py     示例主检查 fanout/slow、模拟子检查、结果描述
  worker.py     独立工作进程
  api.py        标准库 HTTP 接口
  __main__.py   CLI（serve/worker/submit/status/result/demo）
tests/
  test_queue.py 集成测试
  run_tests.py  一条命令入口（计时 + 80s 预算）
```
