-- 发布前检查队列：SQLite 持久化 schema
--
-- 状态约定
--   runs.status      : pending -> running <-> paused -> admitted -> running ... -> done
--                      （任何非终态）-> cancelled
--   children.status  : waiting -> admitted -> claimed -> accepted -> done
--                      claimed -> paused -> waiting -> admitted -> claimed ... -> accepted
--                      waiting/admitted/claimed/paused -> cancelled
--                      paused 表示子检查自己也挂起了：已交出一批下级检查并让出名额，
--                      等该批齐全后重新进入全局名额队列（waiting）再被领取续跑。
--   jobs.status      : queued -> running -> done
--                      jobs 是“执行位”令牌：主检查暂停时归还执行位，
--                      子检查全部接纳后自动重新入队，等待续跑。
--
-- children 是一棵树：parent_child_id 为 NULL 的直属主检查，否则是某个子检查
-- 自己提交的下级批次。所有层级共享同一全局名额（见 core._admit）。
--
-- 时间一律为 Unix 秒（REAL）。所有状态迁移都在 BEGIN IMMEDIATE 事务内完成，
-- 因而“领取 / 续租 / 接手 / 接纳结果 / 放行名额”彼此原子。

PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    id               TEXT PRIMARY KEY,
    check_name       TEXT NOT NULL,
    params_json      TEXT NOT NULL,
    status           TEXT NOT NULL,
    result_json      TEXT,
    error            TEXT,
    state_json       TEXT,              -- 暂停时交回、续跑时带回的状态
    cursor           TEXT NOT NULL,     -- opacity key，每次领取轮换
    lease_owner      TEXT,
    lease_token      INTEGER NOT NULL DEFAULT 0,
    lease_expires_at REAL,
    created_at       REAL NOT NULL,
    updated_at       REAL NOT NULL,
    finished_at      REAL
);

CREATE INDEX IF NOT EXISTS runs_status ON runs(status, lease_expires_at);

-- 执行位令牌：一个 run 同时最多只有一个 queued 令牌。
CREATE TABLE IF NOT EXISTS jobs (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id           TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    owner            TEXT,
    status           TEXT NOT NULL,
    lease_token      INTEGER NOT NULL DEFAULT 0,
    lease_expires_at REAL,
    claimed_at       REAL,
    completed_at     REAL,
    error            TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS jobs_one_queued_per_run
    ON jobs(run_id) WHERE status = 'queued';

CREATE INDEX IF NOT EXISTS jobs_status ON jobs(status);

CREATE TABLE IF NOT EXISTS children (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id           TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    -- NULL = 主检查直接提交的批次；否则是某个子检查自己提交的下级批次。
    parent_child_id  INTEGER REFERENCES children(id) ON DELETE CASCADE,
    batch_no         INTEGER NOT NULL,
    idx              INTEGER NOT NULL,
    seq              INTEGER NOT NULL,   -- 全局入队序号（批内 FIFO）
    name             TEXT NOT NULL,
    payload_json     TEXT NOT NULL,
    status           TEXT NOT NULL,
    result_json      TEXT,
    error            TEXT,
    state_json       TEXT,               -- 子检查暂停时交回、续跑时带回的状态
    run_check        INTEGER NOT NULL DEFAULT 0,  -- 下级批次齐全后是否自动续跑
    lease_owner      TEXT,
    lease_token      INTEGER NOT NULL DEFAULT 0,
    lease_expires_at REAL,
    admitted_at      REAL,
    finished_at      REAL,
    UNIQUE(run_id, batch_no, idx)
);

-- 每个 run 内 batch_no 全局唯一（含所有层级），因此上面的唯一约束仍成立。
-- “同一父下同时最多一批未完成子检查”由核心在 BEGIN IMMEDIATE 事务中保证。
CREATE INDEX IF NOT EXISTS children_waiting ON children(status, seq);
CREATE INDEX IF NOT EXISTS children_run_batch ON children(run_id, batch_no, idx);
CREATE INDEX IF NOT EXISTS children_claimable
    ON children(status, lease_expires_at);
-- children_parent_batch 在 core._migrate() 里创建：旧库要先补 parent_child_id 列。
