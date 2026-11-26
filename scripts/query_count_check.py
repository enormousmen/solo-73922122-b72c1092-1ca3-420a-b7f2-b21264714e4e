#!/usr/bin/env python3
"""队列刷新成本核对：用不同事务条数实测一次刷新的 PG 连接数与查询次数。

期望结论（与 app/recovery.py 的批量取证实现一致）：
  - 无论队列里有 1 个还是 N 个事务，刷新只新建 1 个 PG 连接；
  - PG 查询次数为固定值（prepared 稳定化轮询 + 5 条全量取证 + 1 次复检），
    不随事务条数增长；
  - calibration_param（参数当前值）每次刷新只扫描 1 次，
    同一参数的多张发布单共用这一份当前值。

用法（本地裸机）：
  TEST_DATABASE_URL='host=/tmp user=recovery dbname=caldb' \
      python3 scripts/query_count_check.py

注意：脚本会清空业务表并构造样例事务，请只在演示/测试库执行。
"""
from __future__ import annotations

import os
import sys
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app import config, recovery, sample, sqlite_store  # noqa: E402
from app.pgdb import pg_conn  # noqa: E402


class CountingCursor:
    def __init__(self, real, counter):
        self._real = real
        self._counter = counter

    def execute(self, sql, *args, **kwargs):
        self._counter["executes"] += 1
        if "FROM calibration_param" in sql:
            self._counter["param_scans"] += 1
        if "FROM pg_prepared_xacts" in sql:
            self._counter["prepared_scans"] += 1
        return self._real.execute(sql, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._real, name)

    def __enter__(self):
        self._real.__enter__()
        return self

    def __exit__(self, *exc):
        return self._real.__exit__(*exc)


class ProxyConn:
    def __init__(self, real, counter):
        self._real = real
        self._counter = counter

    def cursor(self, *args, **kwargs):
        return CountingCursor(self._real.cursor(*args, **kwargs), self._counter)

    def __getattr__(self, name):
        return getattr(self._real, name)

    def __enter__(self):
        self._real.__enter__()
        return self

    def __exit__(self, *exc):
        return self._real.__exit__(*exc)


@contextmanager
def counting_pg_conn(counter, *args, **kwargs):
    counter["connections"] += 1
    with pg_conn(*args, **kwargs) as conn:
        yield ProxyConn(conn, counter)


def reset_business_tables() -> None:
    from app.pgdb import init_postgres

    # 先回滚本库残留的预备事务，释放行/表锁，否则后续 DDL/TRUNCATE 会被阻塞
    with pg_conn(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT x.gid FROM pg_prepared_xacts x"
                " JOIN pg_database d ON d.datname = x.database"
                " WHERE d.datname = current_database() AND x.gid LIKE 'GX-%'"
            )
            for (gid,) in cur.fetchall():
                cur.execute(f"ROLLBACK PREPARED '{gid}'")
    init_postgres()  # 全新库幂等建表
    with pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "TRUNCATE param_revision, txn_commit_marker, publish_order,"
                " calibration_param RESTART IDENTITY CASCADE"
            )
    init_postgres()  # 重新播种内置参数


def reset_sqlite() -> None:
    for p in (config.WEB_SQLITE_PATH, config.COORD_SQLITE_PATH):
        for suffix in ("", "-wal", "-shm"):
            try:
                Path(p + suffix).unlink()
            except FileNotFoundError:
                pass
    sqlite_store.init_coord_db()
    sqlite_store.init_web_db()


def measure(n: int, counter: dict) -> tuple[int, int, int, int, int]:
    # 每轮独立计数：清空业务表与两个 SQLite 库后再构造 n 个事务
    reset_business_tables()
    reset_sqlite()
    # 混合 8 种现场，保证各判定分支都被走到
    kinds = list(sample.SCENARIOS)
    for i in range(n):
        sample.create_scenario(kinds[i % len(kinds)])
    counter.update(connections=0, executes=0, param_scans=0, prepared_scans=0)
    items = recovery.list_transactions()
    # 待核实现场会在参数行留下后续校准号 GX-LATER-RECAL，
    # 它也在 gxid 并集中（有登记/痕迹即列出的既有规则），故队列项 >= n。
    return (
        len(items),
        counter["connections"],
        counter["executes"],
        counter["param_scans"],
        counter["prepared_scans"],
    )


def main() -> int:
    counter: dict = {}
    config.ensure_sqlite_dirs()
    sqlite_store.init_coord_db()
    sqlite_store.init_web_db()
    original_pg_conn = recovery.pg_conn
    recovery.pg_conn = lambda *a, **k: counting_pg_conn(counter, *a, **k)  # type: ignore[assignment]
    try:
        reset_business_tables()
        print(f"{'事务条数':>8} | {'队列项':>6} | {'新建连接':>8} | {'查询总数':>8} | {'参数表扫描':>10} | {'预备表扫描':>10}")
        print("-" * 78)
        baseline_query = None
        ok = True
        for n in (1, 5, 10, 25):
            got = measure(n, counter)
            items_n, conns, queries, param_scans, prep_scans = got
            if baseline_query is None:
                baseline_query = queries
            stable = conns == 1 and queries == baseline_query and param_scans == 1
            # 队列项不少于构造的事务数（额外项只可能来自样例留下的后续校准号）
            ok = ok and stable and items_n >= n
            print(
                f"{n:>8} | {items_n:>6} | {conns:>8} | {queries:>8} |"
                f" {param_scans:>10} | {prep_scans:>10}   {'OK' if stable else 'FAIL'}"
            )
    finally:
        recovery.pg_conn = original_pg_conn  # type: ignore[assignment]

    print()
    if ok:
        print("结论：连接数恒为 1、查询总数恒定、参数当前值每次刷新只取 1 份，与事务条数无关。")
        return 0
    print("结论：存在随事务条数增长的成本，请检查批量取证实现。")
    return 1


if __name__ == "__main__":
    sys.exit(main())
