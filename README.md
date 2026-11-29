# 发布前检查队列（release_queue）

单机、持久化的任务队列，用来跑发布前检查。只依赖 Python 3.10+ 标准库与
SQLite，无需安装任何第三方包。

- **提交方**通过 HTTP 接口提交主检查、查询进度、取最终结果。
- **多个独立工作进程**竞争领取并执行检查；租约有效期内同一任务只有一个
  持有者。
- 主检查跑到一半可以**交回续跑状态 + 一整批子检查并暂停**，腾出执行位置；
  本批结果齐全后，带着保存的状态和本批结果自动继续，也可以再交一批。
- **子检查本身也能挂起**：它是同构的，可以再交一批下级检查并让出名额，
  下级齐全后带着状态与其结果续跑，必要时再交一批，形成任意多层的树。
  上层永远只收到该子检查的**一份最终结果**。
- 所有层级的子检查共享一个**可配置的全局名额上限**；名额按批次轮转，大批次
  不会饿死小批次，挂起的父级与其下级也一视同仁。
- 强杀后同一库重启：已接纳结果、待接手的执行、续跑关系全部恢复。领取过期后
  迟到的挂起/结果一律拒收；已放行/待接手的执行仍占名额。
- 取消主检查会停止各级未完成的工作并释放名额，迟到报告不能让流程重新可领。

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

一条命令，约 4 秒（硬预算 80 秒），覆盖：多轮暂停/续跑（单工作进程、
一次一项）、**多层子检查**、共享名额上限与批次轮转、租约续期与过期接手、
真实进程 `SIGKILL` 后重启恢复（含多层续跑关系）、每批结果只推进一层且只
一次、过期报告隔离、取消各级、HTTP 接口。

---

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/runs` | 提交主检查 `{"check_name": "...", "params": {...}}`，返回 `202 {"run_id": ...}` |
| `GET` | `/runs/{id}` | 进度：状态、批次、每个子检查的 `status` / `admitted` / `waiting_for_slot` |
| `GET` | `/runs/{id}/result` | 最终结果（`status=done` 时可用） |
| `GET` | `/runs/{id}/children` | 只列子检查的放行状态与全局名额占用 |
| `GET` | `/children/{id}` | 某个子检查（任意层级）及其下级批次 |
| `POST` | `/children/{id}/cancel` | 取消某个子检查及其整棵下级子树 |
| `GET` | `/runs?status=done&limit=20` | run 列表 |
| `POST` | `/runs/{id}/cancel` | 取消 |
| `GET` | `/stats` | 队列统计（含 `inflight_children` / 上限） |
| `POST` | `/admin/slots` | 调整全局子检查上限 `{"limit": N}`（不能低于当前占用） |

`GET /runs/{id}` 的 `children[]` 里：

- `status`：`waiting`（等名额）→ `admitted`（已放行）→ `claimed`（执行中）
  → `accepted`（结果已接纳）→ `done`（整批归档）。子检查挂起时是 `paused`
  （已交出下级、不占名额），其下级齐全后回到 `waiting` 再被领取续跑。
- `admitted`：是否已经放行（含后续状态）。
- `waiting_for_slot`：是否还在等名额。
- `paused`：是否正挂起等待自己的下级。
- 每个 batch 另有 `waiting_for_slot` / `admitted_or_claimed` / `completed` 计数。
- `GET /runs/{id}` 只显示直属（顶层）子检查；下级批次用
  `GET /children/{id}` 或 `q.child_status(id)` 查看，模型与 run 同构。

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
    # child.context 同构：直系下级结果、state 等
    if len(child.context["last_batch_results"]) < 2:
        # 子检查自己也可以挂起、交一批下级、让出名额
        q.pause_child(child.child_id, "worker-1", child.lease.token,
                      PauseCommand(children=[...], state={...}, run_check=True))
    else:
        q.submit_child_result(child.child_id, "worker-1", child.lease.token,
                              result={...})
```

也提供了 `Worker` 类（`python3 -m release_queue worker` 用的就是它），
内置模拟检查见 `release_queue/checks.py`。子检查 payload 里的 `"check"` 键
指定它要执行的检查函数（可与主检查同一套，循环派发下级）；`chain` 就是一个
可直接用的多层示例。

## 语义与不变量

- **执行位**：`jobs` 表是主检查的执行位令牌。主检查暂停即归还执行位；带
  `run_check=True` 的暂停会把续跑令牌同时入队，但只有本批最后一条子结果
  被接纳时主检查才真正可领取 —— 每批结果只推进主检查一次。
- **层级与推进**：`children.parent_child_id` 为 `NULL` 的是主检查直属批次，
  否则是某个子检查自己提交的下级。一次子结果被接纳，只会向上推进**一层**：
  直属批次齐全 → 主检查回到 `admitted`；下级批次齐全 → 父级子检查回到
  `waiting` 重新参加名额轮转。一层层向上，直到主检查。
- **子检查挂起**：`pause_child` 把 `claimed` 子检查置为 `paused` 并整批登记
  下级，立即释放它占的名额；下级齐全且 `run_check=True` 时重新排队续跑，
  可以再挂起多轮。它对外只交回一份最终结果。
- **原子暂停**：续跑状态 `state`、整批子检查、续跑意图在同一
  `BEGIN IMMEDIATE` 事务中写入，要么全部生效要么全部不生效。
- **名额**：`waiting`/`paused` 不占名额；`admitted` 和 `claimed` 占名额（含
  租约过期、尚未被接手的）。名额在结果被接纳的同一事务里释放并补放给其它
  批次（按“该批次已获得名额数”轮转，同级按入队序号）。上限为 1 时大批次、
  小批次与续跑的父级交替获得名额。所有层级共用同一个上限。
- **租约**：每次领取分配新的单调递增 `lease_token`；主检查另有轮换
  `cursor`。租约可续期；过期后新所有者领取，旧所有者任何迟到的挂起/结果
  都会以 `stale_lease` 被拒绝（HTTP 409），即使它还没被接手。状态判断在
  租约校验之后，因此迟到报告无法借状态名绕过。
- **崩溃恢复**：所有状态在 SQLite（WAL）里。进程被强杀后，过期的主检查
  回到可领取；过期未完成的子检查回到 `admitted` 等待接手（仍占名额）；已
  接纳子结果、子检查的续跑状态与已排队的下级原样保留。用同一 db 重启工作
  进程即可续跑。旧 schema 的库会自动补齐新列。
- **取消**：`cancel_run` 把各级 `waiting/admitted/claimed/paused` 子检查全部
  置为 `cancelled` 并释放名额；`cancel_child` 取消一棵子树。取消后迟到的
  结果/挂起一律拒收，run/job 不再可领取。因取消而齐全的批次仍按 `run_check`
  推进一次（续跑上下文里能看到 `cancelled` 且无结果的条目）。
- **单批次约束**：一个主检查（或子检查）同时只有一批未完成子检查；未完成时
  不能再暂停交新批（`409`）。`run_check=False` 的批次完成后停留在 `paused`，
  可用 `q.resume_run(run_id)` / `q.resume_child(id)` 挂回。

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
