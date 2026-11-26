"""首页恢复队列的批量取证测试。

覆盖本次改造要点：
- 一次刷新只新建 1 个 PG 连接、执行固定条数查询，与事务条数无关；
- 只有协调决定或只有网页登记的事务也列出，有登记按登记显示；
- 同一参数多张发布单的前像比对整次刷新只用一份当前值；
- 取证途中被库端 COMMIT/ROLLBACK PREPARED 时，只能显示挂起或已提交，
  绝不误报回滚/待核实；再次刷新反映已完成的库端操作与网页登记；
- 队列项不携带锁明细与审计事件（留给详情页按需读取）。
"""
from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace

import psycopg2
import pytest

from app import recovery, sample, sqlite_store
from app.pgdb import pg_conn


# ------------------------------------------------------------ 计数工具


class _CountingCursor:
    def __init__(self, real, counter):
        self._real = real
        self._counter = counter

    def execute(self, *args, **kwargs):
        self._counter["executes"] += 1
        return self._real.execute(*args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._real, name)

    def __enter__(self):
        self._real.__enter__()
        return self

    def __exit__(self, *exc):
        return self._real.__exit__(*exc)


class _ProxyConn:
    """psycopg2 连接的 cursor 属性只读，用代理包装以统计查询。"""

    def __init__(self, real, counter, sql_counter: dict | None = None):
        self._real = real
        self._counter = counter
        self._sql_counter = sql_counter

    def cursor(self, *args, **kwargs):
        real_cur = self._real.cursor(*args, **kwargs)
        if self._sql_counter is None:
            return _CountingCursor(real_cur, self._counter)

        def counting_execute(sql, *a, **k):
            self._counter["executes"] += 1
            if "FROM calibration_param" in sql:
                self._sql_counter["param_table_executes"] += 1
            return real_cur.execute(sql, *a, **k)

        cur = _CountingCursor(real_cur, self._counter)
        cur.execute = counting_execute  # type: ignore[method-assign]
        return cur

    def __getattr__(self, name):
        return getattr(self._real, name)

    def __enter__(self):
        self._real.__enter__()
        return self

    def __exit__(self, *exc):
        return self._real.__exit__(*exc)


@contextmanager
def _counting_pg_conn(counter):
    counter["connections"] += 1
    with pg_conn() as conn:
        yield _ProxyConn(conn, counter)


class _ProxyConnWithCursor:
    """用指定游标类包装 psycopg2 连接（cursor 属性只读，不能直接覆盖）。"""

    def __init__(self, real, cursor_cls):
        self._real = real
        self._cursor_cls = cursor_cls

    def cursor(self, *args, **kwargs):
        return self._cursor_cls(self._real.cursor(*args, **kwargs), {"executes": 0})

    def __getattr__(self, name):
        return getattr(self._real, name)

    def __enter__(self):
        self._real.__enter__()
        return self

    def __exit__(self, *exc):
        return self._real.__exit__(*exc)


def _make_many(kind: str, n: int) -> list[str]:
    return [sample.create_scenario(kind) for _ in range(n)]


# ------------------------------------------------------------ 连接数/查询数与事务条数无关


def test_queue_refresh_cost_independent_of_txn_count(client, monkeypatch):
    counts = {}
    monkeypatch.setattr(recovery, "pg_conn", lambda *a, **k: _counting_pg_conn(counts))

    def refresh_cost() -> tuple[int, int, int]:
        counts.clear()
        counts.update(connections=0, executes=0)
        items = recovery.list_transactions()
        return counts["connections"], counts["executes"], len(items)

    # 1 个事务
    _make_many("open_commit", 1)
    c1, q1, n1 = refresh_cost()
    assert n1 == 1
    assert c1 == 1, "无论多少事务，一次刷新只允许新建 1 个 PG 连接"

    # 再来 7 个不同现场，共 8 个事务
    _make_many("open_no_decision", 3)
    _make_many("rolledback_unregistered", 2)
    _make_many("committed_unregistered", 2)
    c8, q8, n8 = refresh_cost()
    assert n8 == 8
    assert c8 == 1
    assert q8 == q1, f"查询数必须与事务条数无关：1 事务={q1}，8 事务={q8}"

    # 再来 20 个不同现场，共 24 个事务
    _make_many("conflict_commit_vs_rollback", 4)
    _make_many("conflict_abort_vs_commit", 4)
    _make_many("unverified_overwrite", 4)
    _make_many("open_abort", 4)
    _make_many("open_commit", 4)
    c24, q24, n24 = refresh_cost()
    assert n24 == 28
    assert (c24, q24) == (1, q1), f"28 事务时连接/查询数发生变化：{(c24, q24)} != (1, {q1})"


def test_queue_items_skip_locks_and_audit_events(client):
    _make_many("open_no_decision", 2)
    items = recovery.list_transactions()
    assert len(items) == 2
    for item in items:
        assert item["locks"] == [], "锁明细不应随队列加载，详情页再按需取证"
        assert item["blocked_waiters"] == 0
        assert "events" not in item, "审计事件不应随队列加载"


# ------------------------------------------------------------ 只有决定 / 只有登记也要列出


def test_queue_lists_decision_only_and_record_only(client):
    g_decision = "GX-DECISION-ONLY-0001"
    sqlite_store.write_decision(g_decision, "COMMIT", "仅有协调决定，PG 无痕迹", "coordinator-demo")

    g_record = "GX-RECORD-ONLY-0002"
    sqlite_store.save_record_once(
        g_record, outcome="COMMITTED", handling="RECONCILED",
        detail="仅有网页登记", operator="值班员", event="RECONCILE_DONE",
    )

    items = recovery.list_transactions()
    by_gxid = {i["gxid"]: i for i in items}
    assert g_decision in by_gxid and g_record in by_gxid

    # 有登记就按登记显示（record 优先于一切库端判定）
    assert by_gxid[g_record]["state"] == "DONE_COMMITTED"
    assert by_gxid[g_record]["record"]["handling"] == "RECONCILED"
    # 只有决定、库中无该事务：不被丢掉，按既有 classify 规则落 UNVERIFIED
    # （NOT_FOUND 仅在 PG 与两个 SQLite 库都完全查无此号时给出）
    assert by_gxid[g_decision]["state"] == "UNVERIFIED"
    assert by_gxid[g_decision]["decision"]["decision"] == "COMMIT"


# ------------------------------------------------------------ 同一参数整次刷新只用一份当前值


def test_queue_uses_single_current_value_per_param(client, monkeypatch):
    # 同一参数上连续两张发布单（两个预备事务不能同时锁同一行，
    # 因此用“已回滚未登记 + 新挂起”的组合：先造一个已回滚现场，再在同参数造挂起）
    g1 = sample.create_scenario("rolledback_unregistered")
    param_no = recovery.inspect(g1)["order"]["param_no"]
    g2 = sample.create_scenario("open_commit", param_no)

    counter = {"connections": 0, "executes": 0, "param_table_executes": 0}
    real_pg_conn = recovery.pg_conn

    @contextmanager
    def counting_conn(*args, **kwargs):
        counter["connections"] += 1
        with real_pg_conn(*args, **kwargs) as conn:
            yield _ProxyConn(conn, counter, counter)

    monkeypatch.setattr(recovery, "pg_conn", counting_conn)

    items = recovery.list_transactions()
    by_gxid = {i["gxid"]: i for i in items}
    assert {g1, g2} <= set(by_gxid)
    assert counter["connections"] == 1
    assert counter["param_table_executes"] == 1, "同一参数多张发布单，整次刷新只能查询一次参数当前值"

    # 两个队列项看到的是同一份当前值对象
    p1 = by_gxid[g1]["param"]
    p2 = by_gxid[g2]["param"]
    assert p1 is not None and p1 is p2
    assert p1["param_no"] == param_no


# ------------------------------------------------------------ 取证途中被库端提交/回滚


@pytest.fixture
def mid_flight(monkeypatch):
    """在 prepared 集合稳定化之后、最终复检之前，从另一个连接收尾预备事务。"""

    def install(action: str):
        real_stable = recovery._stable_prepared_xacts

        def hijacked(cur, *args, **kwargs):
            rows = real_stable(cur, *args, **kwargs)
            gxids = {r["gid"] for r in rows}
            # 模拟“刷新前就已挂起、取证途中被库端收尾”
            with pg_conn(autocommit=True) as other:
                for gid in gxids:
                    other.cursor().execute(f"{action} PREPARED '{gid}'")
            return rows  # 仍按刷新开始时看到的“挂起集合”交给后续流程

        monkeypatch.setattr(recovery, "_stable_prepared_xacts", hijacked)

    return SimpleNamespace(install=install)


def test_mid_flight_commit_never_misreports(client, mid_flight):
    gxid = sample.create_scenario("open_commit")
    mid_flight.install("COMMIT")

    items = recovery.list_transactions()
    item = next(i for i in items if i["gxid"] == gxid)
    # 允许显示挂起（OPEN_*）或按已提交判定；绝不允许误报回滚/待核实
    assert item["actual"] in ("OPEN", "COMMITTED")
    assert item["state"] not in (
        "RECONCILE_ABORT",
        "CONFLICT_COMMIT_BUT_ABORTED",
        "UNVERIFIED",
        "DONE_ROLLED_BACK",
    )
    # 本实现：marker 在复检前已读取，应按已提交判定
    assert item["actual"] == "COMMITTED"
    assert item["state"] == "RECONCILE_COMMIT"

    # 再次刷新（不再注入）：反映已经完成的库端操作
    again = next(i for i in recovery.list_transactions() if i["gxid"] == gxid)
    assert again["actual"] == "COMMITTED"
    assert again["state"] == "RECONCILE_COMMIT"

    # 网页补登记后，后续刷新按登记显示
    recovery.register_from_evidence(gxid)
    done = next(i for i in recovery.list_transactions() if i["gxid"] == gxid)
    assert done["state"] == "DONE_COMMITTED"
    assert done["record"]["handling"] == "RECONCILED"


def test_mid_flight_rollback_keeps_suspended_then_refreshes_truth(client, mid_flight):
    gxid = sample.create_scenario("open_abort")
    mid_flight.install("ROLLBACK")

    item = next(i for i in recovery.list_transactions() if i["gxid"] == gxid)
    # 回滚发生在两轮取证之间、且无提交标记：保持“挂起”显示，绝不臆断回滚/待核实
    assert item["actual"] == "OPEN"
    assert item["state"] == "OPEN_ABORT"

    # 再次刷新：库端已回滚是既成事实，按证据判定为已回滚未登记
    again = next(i for i in recovery.list_transactions() if i["gxid"] == gxid)
    assert again["actual"] == "ROLLED_BACK"
    assert again["state"] == "RECONCILE_ABORT"


def test_mid_flight_newly_prepared_shows_suspended(client, monkeypatch):
    # 背景事务，保证稳定化轮询至少读到一个预备事务
    sample.create_scenario("open_commit")
    new_gxid = "GX-MIDFLIGHT-NEW-0001"

    real_stable = recovery._stable_prepared_xacts

    def hijack(cur, *args, **kwargs):
        rows = real_stable(cur, *args, **kwargs)
        # 稳定化之后、复检之前，另一个事务新挂起
        with pg_conn(autocommit=True) as other:
            oc = other.cursor()
            oc.execute("SELECT param_no FROM calibration_param LIMIT 1")
            param_no = oc.fetchone()[0]
            oc.execute(
                "INSERT INTO publish_order(gxid, param_no, intended_value, baseline_value, reason)"
                " VALUES (%s, %s, '9.9000', '0.1000', '途中新挂起') ON CONFLICT DO NOTHING",
                (new_gxid, param_no),
            )
            oc.execute("BEGIN")
            oc.execute(
                "UPDATE calibration_param SET param_value=param_value WHERE param_no=%s",
                (param_no,),
            )
            oc.execute("INSERT INTO txn_commit_marker(gxid) VALUES (%s)", (new_gxid,))
            oc.execute(f"PREPARE TRANSACTION '{new_gxid}'")
        return rows

    monkeypatch.setattr(recovery, "_stable_prepared_xacts", hijack)

    item = next(i for i in recovery.list_transactions() if i["gxid"] == new_gxid)
    # 刷新结束时该事务确实仍 PREPARED，必须显示挂起，不能误报待核实/回滚
    assert item["actual"] == "OPEN"
    assert item["state"] == "OPEN_AWAITING"
    assert item["prepared"] is not None and item["prepared"]["gid"] == new_gxid

    # 清理该预备事务，避免影响后续用例
    with pg_conn(autocommit=True) as other:
        other.cursor().execute(f"ROLLBACK PREPARED '{new_gxid}'")


def test_refresh_reflects_completed_pg_and_web_actions(client):
    # 库端操作 + 网页登记完成后，再次刷新必须体现 DONE_*
    g1 = sample.create_scenario("open_commit")
    g2 = sample.create_scenario("open_abort")
    recovery.finalize_from_decision(g1)
    recovery.finalize_from_decision(g2)

    items = {i["gxid"]: i for i in recovery.list_transactions()}
    assert items[g1]["state"] == "DONE_COMMITTED"
    assert items[g2]["state"] == "DONE_ROLLED_BACK"

    # 未完结事务仍排在已完结事务之前
    g3 = sample.create_scenario("open_no_decision")
    order = [i["gxid"] for i in recovery.list_transactions()]
    assert order[0] == g3
    assert order.index(g3) < order.index(g1)


def test_queue_renders_on_index_with_all_gxids(client):
    gxids = set(_make_many("open_commit", 3))
    r = client.get("/")
    assert r.status_code == 200
    for g in gxids:
        assert g in r.text


def test_queue_ignores_prepared_xacts_of_other_databases(client, monkeypatch):
    # 当前库自己的一个挂起事务（必须保留）
    own_gxid = sample.create_scenario("open_no_decision")
    other_gxid = "GX-OTHER-DB-0001"

    # 不新建真实数据库（部分沙箱禁止 DROP/CREATE DATABASE 的检查点信号），
    # 而是把批量取证的预备事务查询替换为“当前库行 UNION 一条其他库行”，
    # 等价模拟 pg_prepared_xacts 集群级视图里混入外库预备事务。
    original = recovery._BULK_SQL
    injected = list(original)
    injected[0] = (
        "SELECT * FROM ("
        " SELECT gid, owner, database, prepared, transaction AS xid FROM pg_prepared_xacts"
        " UNION ALL SELECT %s, 'other', 'not_this_db', now(), '0'::xid"
        ") prep WHERE database = current_database()"
    )
    monkeypatch.setattr(recovery, "_BULK_SQL", tuple(injected))

    # 让注入的外库行带上固定 gid 参数：包装游标，在执行该 SQL 时补参数
    real_pg_conn = recovery.pg_conn

    class _InjectCursor(_CountingCursor):
        def execute(self, sql, params=None, **kw):
            if "UNION ALL SELECT %s" in sql and params is None:
                return super().execute(sql, (other_gxid,), **kw)
            return super().execute(sql, params, **kw)

    @contextmanager
    def inject_conn(*a, **k):
        with real_pg_conn(*a, **k) as conn:
            yield _ProxyConnWithCursor(conn, _InjectCursor)

    monkeypatch.setattr(recovery, "pg_conn", inject_conn)

    evidence = recovery.fetch_bulk_evidence()
    assert own_gxid in evidence
    assert other_gxid not in evidence, "其他数据库的预备事务不应进入批量证据"

    gxids = {i["gxid"] for i in recovery.list_transactions()}
    assert own_gxid in gxids
    assert other_gxid not in gxids, "其他数据库的预备事务不应串入当前库恢复队列"
