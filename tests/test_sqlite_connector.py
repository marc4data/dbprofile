"""Tests for the SQLite connector + sqlite branches in s01/s02.

SQLite has several SQL-feature gaps that required overriding the
BaseConnector defaults (no TABLESAMPLE, no DATE_TRUNC, no PERCENTILE_CONT,
REGEXP not registered by default, no generate_series, no schemas).
Each override gets a focused test here.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from dbprofile.connectors.base import SQLiteConnector, get_connector

# ── Fixtures ─────────────────────────────────────────────────────────────────


@pytest.fixture
def tiny_sqlite_db(tmp_path) -> Path:
    """Create a small SQLite file with two tables for connector tests."""
    db_path = tmp_path / "tiny.db"
    conn = sqlite3.connect(str(db_path))
    conn.executescript("""
        CREATE TABLE customers (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            email TEXT,
            signup_date DATE
        );
        CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            customer_id INTEGER,
            amount REAL,
            order_date DATE
        );
        INSERT INTO customers (name, email, signup_date) VALUES
            ('alice', 'alice@example.com', '2026-01-01'),
            ('bob',   'bob@invalid',       '2026-01-15'),
            ('carol', NULL,                '2026-02-01'),
            ('dave',  'dave@example.com',  '2026-02-15');
        INSERT INTO orders (customer_id, amount, order_date) VALUES
            (1, 19.99, '2026-01-05'),
            (1, 29.99, '2026-01-12'),
            (2, 49.99, '2026-01-20'),
            (4, 99.99, '2026-02-20');
    """)
    conn.commit()
    conn.close()
    return db_path


@pytest.fixture
def connector(tiny_sqlite_db) -> SQLiteConnector:
    return SQLiteConnector(database_path=str(tiny_sqlite_db))


# ── Connection + read-only ──────────────────────────────────────────────────


class TestConnection:
    def test_opens_via_file_path(self, tiny_sqlite_db):
        c = SQLiteConnector(database_path=str(tiny_sqlite_db))
        assert c.execute("SELECT 1 AS x")[0]["x"] == 1
        c.close()

    def test_opens_via_existing_conn(self):
        raw = sqlite3.connect(":memory:")
        c = SQLiteConnector(conn=raw)
        assert c.execute("SELECT 42 AS x")[0]["x"] == 42
        c.close()

    def test_in_memory_default(self):
        c = SQLiteConnector()
        assert c.execute("SELECT 1 AS x")[0]["x"] == 1
        c.close()

    def test_file_path_opens_read_only(self, connector):
        # Writing to the underlying file should fail because we opened it
        # with mode=ro via URI.
        with pytest.raises(sqlite3.OperationalError):
            connector.execute("INSERT INTO customers (name) VALUES ('eve')")


# ── Abstract methods ────────────────────────────────────────────────────────


class TestGetTables:
    def test_returns_user_tables_only(self, connector):
        tables = connector.get_tables("main")
        assert set(tables) == {"customers", "orders"}

    def test_skips_sqlite_internal_tables(self, tiny_sqlite_db):
        # AUTOINCREMENT creates a sqlite_sequence table — should not appear.
        conn = sqlite3.connect(str(tiny_sqlite_db))
        try:
            conn.execute("CREATE TABLE thing (id INTEGER PRIMARY KEY AUTOINCREMENT)")
            conn.commit()
        finally:
            conn.close()
        c = SQLiteConnector(database_path=str(tiny_sqlite_db))
        try:
            tables = c.get_tables("main")
            assert "sqlite_sequence" not in tables
            assert "thing" in tables
        finally:
            c.close()


class TestGetColumns:
    def test_returns_pragma_columns(self, connector):
        cols = connector.get_columns("customers", "main")
        names = [c["name"] for c in cols]
        assert names == ["id", "name", "email", "signup_date"]

    def test_includes_data_type_and_nullable(self, connector):
        cols = {c["name"]: c for c in connector.get_columns("customers", "main")}
        assert cols["id"]["data_type"] == "INTEGER"
        assert cols["name"]["is_nullable"] is False        # NOT NULL constraint
        assert cols["email"]["is_nullable"] is True
        assert "ordinal_position" in cols["id"]


class TestGetSchemas:
    def test_returns_main_only(self, connector):
        assert connector.get_schemas() == ["main"]


# ── SQL-flavor overrides ────────────────────────────────────────────────────


class TestQualifiedTable:
    def test_returns_bare_name(self, connector):
        assert connector.qualified_table("orders", "main") == "orders"


class TestSampleClause:
    def test_always_empty(self, connector):
        # SQLite has no TABLESAMPLE; we never emit one
        assert connector.sample_clause(0.05) == ""
        assert connector.sample_clause(1.0) == ""


class TestDateTruncDay:
    def test_uses_sqlite_date_function(self, connector):
        assert connector.date_trunc_day("order_date") == "DATE(order_date)"

    def test_truncation_runs_against_real_data(self, connector):
        # Confirm the emitted SQL actually works in SQLite.
        rows = connector.execute(
            f"SELECT {connector.date_trunc_day('order_date')} AS day, "
            f"COUNT(*) AS n FROM orders GROUP BY 1 ORDER BY 1"
        )
        assert len(rows) == 4
        assert rows[0]["day"] == "2026-01-05"


class TestPercentileSql:
    def test_returns_one_row_with_per_percentile_columns(self, connector):
        sql = connector.percentile_sql("amount", "orders", [0.25, 0.5, 0.75])
        rows = connector.execute(sql)
        assert len(rows) == 1
        # nearest-rank percentiles on [19.99, 29.99, 49.99, 99.99]
        assert "p25" in rows[0]
        assert "p50" in rows[0]
        assert "p75" in rows[0]


class TestRegexpFunctionRegistered:
    def test_regexp_function_works(self, connector):
        # Without our registered function, this query would error.
        rows = connector.execute(
            "SELECT COUNT(*) AS n FROM customers WHERE email REGEXP '^[^@]+@[^@]+\\.[^@]+$'"
        )
        # alice@example.com and dave@example.com pass; bob@invalid fails (no
        # TLD); NULL row is filtered by REGEXP returning 0.
        assert rows[0]["n"] == 2

    def test_regex_match_produces_runnable_sql(self, connector):
        expr = connector.regex_match("email", r"^[a-z]+@")
        rows = connector.execute(f"SELECT name FROM customers WHERE {expr}")
        names = {r["name"] for r in rows}
        assert names == {"alice", "bob", "dave"}    # NULL email excluded

    def test_regex_match_escapes_single_quotes(self, connector):
        # Pattern with a quote in it shouldn't break the SQL.
        expr = connector.regex_match("name", "ali'ce")
        # Just make sure it doesn't raise when executed
        connector.execute(f"SELECT name FROM customers WHERE {expr}")


class TestGenerateDateSpine:
    def test_recursive_cte_runs_and_fills_gaps(self, connector):
        sql = connector.generate_date_spine(
            "2026-01-01", "2026-01-31", "order_date", "orders"
        )
        rows = connector.execute(sql)
        # 31 days in the spine
        assert len(rows) == 31
        # Day with data shows up
        bydate = {r["d"]: r["n"] for r in rows}
        assert bydate["2026-01-05"] == 1
        # Day without data appears with zero
        assert bydate["2026-01-09"] == 0


# ── Factory wiring ──────────────────────────────────────────────────────────


class TestFactory:
    def test_get_connector_returns_sqlite_for_sqlite_dialect(self, tiny_sqlite_db):
        cfg = SimpleNamespace(
            connection=SimpleNamespace(dialect="sqlite",
                                       database_path=str(tiny_sqlite_db)),
            checks=SimpleNamespace(sample_method="bernoulli"),
        )
        c = get_connector(cfg)
        assert isinstance(c, SQLiteConnector)
        c.close()


# ── Config validator ────────────────────────────────────────────────────────


class TestConfigValidation:
    def test_sqlite_requires_database_path(self):
        from dbprofile.config import ConnectionConfig
        with pytest.raises(Exception):  # ValidationError wrapping the ValueError
            ConnectionConfig(dialect="sqlite")  # missing database_path

    def test_sqlite_with_database_path_validates(self, tmp_path):
        from dbprofile.config import ConnectionConfig
        cfg = ConnectionConfig(dialect="sqlite", database_path=str(tmp_path / "x.db"))
        assert cfg.dialect == "sqlite"


# ── Notebook setup template ─────────────────────────────────────────────────


class TestS01SetupSQLite:
    def test_setup_cell_uses_sqlite3_and_readonly_uri(self):
        from dbprofile.notebook.sections.s01_setup import _build_setup_source
        cfg = SimpleNamespace(
            connection=SimpleNamespace(dialect="sqlite",
                                       database_path="/path/to/x.db"),
            scope=SimpleNamespace(database=None, dataset=None, project=None,
                                  schemas=[]),
        )
        src = _build_setup_source(cfg=cfg, schema_name="main",
                                  connector_type="sqlite")
        assert "import sqlite3" in src
        # Read-only URI form
        assert "file:" in src and "?mode=ro" in src
        # pandas-based sql() helper
        assert "pd.read_sql_query" in src
        # No connector cruft from other dialects
        assert "snowflake.connector" not in src
        assert "import duckdb" not in src
        assert "from google.cloud" not in src


# ── Notebook s02 sqlite branches ────────────────────────────────────────────


class TestS02SQLite:
    def test_date_trunc_day_uses_sqlite_DATE(self):
        from dbprofile.notebook.sections.s02_data_gather import _date_trunc_day
        assert _date_trunc_day("sqlite", "order_date") == "DATE(order_date)"

    def test_sample_clause_is_empty_for_sqlite(self):
        from dbprofile.notebook.sections.s02_data_gather import _sample_clause
        # Regardless of pct, sqlite always returns empty (no TABLESAMPLE).
        assert _sample_clause("sqlite", 5.0) == ""
        assert _sample_clause("sqlite", 100.0) == ""

    def test_table_ref_is_bare_name_for_sqlite(self):
        from dbprofile.notebook.sections.s02_data_gather import _table_ref
        cfg = SimpleNamespace(
            scope=SimpleNamespace(database=None, dataset=None, project=None,
                                  schemas=[]),
            connection=SimpleNamespace(database_path="/x.db", project=None),
        )
        ref = _table_ref(connector_type="sqlite", table="fixture",
                         schema_name="main", cfg=cfg)
        assert ref == "fixture"
