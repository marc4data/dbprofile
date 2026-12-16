"""Tests for the PostgresConnector + postgres branches in config/s01/s02.

Two layers:

  1. Offline — SQL-rendering overrides, config validation, and the notebook
     template branches. These run everywhere, no server needed.
  2. Integration — real queries against a live Postgres. Skipped unless
     PGPROFILE_TEST_DSN (or the POSTGRES_NCAA_FOOTBALL_* vars) point at a
     reachable database.

The BaseConnector defaults were written against Postgres syntax, so the
offline tests focus on the handful of places where Postgres genuinely
differs — TABLESAMPLE without PERCENT, quoted identifiers, schema filtering.
"""

from __future__ import annotations

import os
from types import SimpleNamespace

import pytest

from dbprofile.connectors.base import PostgresConnector, get_connector

# ── Offline fixtures ─────────────────────────────────────────────────────────


class _FakeConn:
    """Minimal stand-in for a psycopg connection.

    Only needs to absorb `read_only = True`; the SQL-rendering methods under
    test never touch the wire.
    """
    read_only = False

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def offline() -> PostgresConnector:
    """A connector with a fake connection — exercises SQL rendering only.

    `database` is passed explicitly so __init__ skips its current_database()
    probe, which would need a real server.
    """
    return PostgresConnector(conn=_FakeConn(), database="cfdb")


# ── SQL-flavor overrides (offline) ──────────────────────────────────────────


class TestQualifiedTable:
    def test_quotes_schema_and_table(self, offline):
        assert offline.qualified_table("raw_games", "public") == '"public"."raw_games"'

    def test_quoting_preserves_mixed_case(self, offline):
        # Unquoted, Postgres would fold this to gamestats and fail to find it.
        assert offline.qualified_table("GameStats", "public") == '"public"."GameStats"'


class TestSampleClause:
    def test_bernoulli_has_no_percent_keyword(self, offline):
        # BigQuery spells it "(15.00 PERCENT)"; Postgres rejects that.
        assert offline.sample_clause(0.15) == "TABLESAMPLE BERNOULLI (15.00)"

    def test_system_method(self, offline):
        offline.sample_method = "system"
        assert offline.sample_clause(0.15) == "TABLESAMPLE SYSTEM (15.00)"

    def test_full_scan_emits_nothing(self, offline):
        assert offline.sample_clause(1.0) == ""


class TestRegexMatch:
    def test_uses_posix_operator(self, offline):
        assert offline.regex_match("team", "^[A-Z]") == "team ~ '^[A-Z]'"

    def test_escapes_single_quotes(self, offline):
        assert offline.regex_match("team", "O'Brien") == "team ~ 'O''Brien'"

    def test_not_match_wraps_the_match(self, offline):
        assert offline.regex_not_match("team", "^A") == "NOT (team ~ '^A')"


class TestInheritedDefaults:
    """The base implementations are already Postgres syntax — assert we did
    not accidentally override them into something else."""

    def test_date_trunc_day(self, offline):
        assert offline.date_trunc_day("kickoff") == "DATE_TRUNC('day', kickoff)"

    def test_percentile_sql_is_ansi(self, offline):
        sql = offline.percentile_sql("points", '"public"."games"', [0.25, 0.5])
        assert "PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY points) AS p25" in sql
        assert "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY points) AS p50" in sql

    def test_date_spine_uses_generate_series(self, offline):
        sql = offline.generate_date_spine(
            "2015-09-01", "2015-09-10", "kickoff", '"public"."games"'
        )
        assert "generate_series" in sql
        assert "LEFT JOIN daily" in sql


# ── Catalog query construction (offline) ────────────────────────────────────


def _capture_sql(connector, monkeypatch) -> list[str]:
    """Swap execute() for a recorder that returns no rows."""
    seen: list[str] = []

    def _record(sql: str) -> list:
        seen.append(sql)
        return []

    monkeypatch.setattr(connector, "execute", _record)
    return seen


class TestCatalogQueries:
    def test_get_columns_filters_on_schema_and_table(self, monkeypatch, offline):
        seen = _capture_sql(offline, monkeypatch)
        offline.get_columns("raw_games", "public")
        assert "table_schema = 'public'" in seen[0]
        assert "table_name   = 'raw_games'" in seen[0]
        assert "information_schema.columns" in seen[0]

    def test_get_tables_excludes_views(self, monkeypatch, offline):
        seen = _capture_sql(offline, monkeypatch)
        offline.get_tables("public")
        assert "table_type = 'BASE TABLE'" in seen[0]
        assert "table_schema = 'public'" in seen[0]

    def test_get_schemas_excludes_system_schemas(self, monkeypatch, offline):
        seen = _capture_sql(offline, monkeypatch)
        offline.get_schemas()
        assert "information_schema" in seen[0]
        # pg_catalog, pg_toast, pg_temp_* all caught by the LIKE
        assert "pg\\_%" in seen[0]

    def test_identifier_quotes_are_escaped(self, monkeypatch, offline):
        seen = _capture_sql(offline, monkeypatch)
        offline.get_columns("odd'name", "public")
        assert "'odd''name'" in seen[0]


# ── Read-only session ───────────────────────────────────────────────────────


class TestReadOnlySession:
    def test_sets_read_only_on_the_connection(self):
        fake = _FakeConn()
        PostgresConnector(conn=fake, database="cfdb")
        assert fake.read_only is True

    def test_survives_a_connection_that_rejects_read_only(self):
        class Stubborn(_FakeConn):
            @property
            def read_only(self):
                return False

            @read_only.setter
            def read_only(self, value):
                raise RuntimeError("pooler does not allow this")

        # Should log and continue, not blow up.
        c = PostgresConnector(conn=Stubborn(), database="cfdb")
        assert c.dialect == "postgres"


# ── Factory wiring ──────────────────────────────────────────────────────────


def _factory_cfg(dialect="postgres", **overrides):
    conn = dict(dialect=dialect, host="localhost", port=5432, database="cfdb",
                user="analyst", password="pw", sslmode=None, dsn=None)
    conn.update(overrides)
    return SimpleNamespace(
        connection=SimpleNamespace(**conn),
        scope=SimpleNamespace(database="cfdb"),
        checks=SimpleNamespace(sample_method="bernoulli"),
    )


class TestFactory:
    @pytest.mark.parametrize("dialect", ["postgres", "postgresql", "POSTGRES"])
    def test_accepts_both_spellings_and_any_case(self, dialect, monkeypatch):
        monkeypatch.setattr(
            "psycopg.connect", lambda **kw: _FakeConn(), raising=False
        )
        c = get_connector(_factory_cfg(dialect=dialect))
        assert isinstance(c, PostgresConnector)

    def test_passes_sample_method_through(self, monkeypatch):
        monkeypatch.setattr("psycopg.connect", lambda **kw: _FakeConn(), raising=False)
        cfg = _factory_cfg()
        cfg.checks.sample_method = "system"
        assert get_connector(cfg).sample_method == "system"

    def test_falls_back_to_scope_database(self, monkeypatch):
        captured = {}

        def _fake_connect(**kw):
            captured.update(kw)
            return _FakeConn()

        monkeypatch.setattr("psycopg.connect", _fake_connect, raising=False)
        get_connector(_factory_cfg(database=None))
        assert captured["dbname"] == "cfdb"     # came from scope.database

    def test_dsn_takes_precedence(self, monkeypatch):
        captured = {}

        def _fake_connect(*args, **kw):
            captured["args"] = args
            captured["kwargs"] = kw
            return _FakeConn()

        monkeypatch.setattr("psycopg.connect", _fake_connect, raising=False)
        get_connector(_factory_cfg(dsn="postgresql://u:p@h:5432/cfdb"))
        assert captured["args"] == ("postgresql://u:p@h:5432/cfdb",)
        assert captured["kwargs"] == {}

    def test_unknown_dialect_lists_postgres(self):
        with pytest.raises(ValueError, match="postgres"):
            get_connector(_factory_cfg(dialect="mysql"))


# ── Config validation ───────────────────────────────────────────────────────


class TestConfigValidation:
    def test_host_and_database_validate(self):
        from dbprofile.config import ConnectionConfig
        cfg = ConnectionConfig(dialect="postgres", host="localhost",
                               database="cfdb", user="analyst", password="pw")
        assert cfg.port is None      # libpq defaults to 5432

    def test_missing_host_raises(self):
        from dbprofile.config import ConnectionConfig
        with pytest.raises(Exception, match="host"):
            ConnectionConfig(dialect="postgres", database="cfdb")

    def test_missing_database_raises(self):
        from dbprofile.config import ConnectionConfig
        with pytest.raises(Exception, match="database"):
            ConnectionConfig(dialect="postgres", host="localhost")

    def test_dsn_alone_is_enough(self):
        from dbprofile.config import ConnectionConfig
        cfg = ConnectionConfig(dialect="postgres",
                               dsn="postgresql://u:p@h:5432/cfdb")
        assert cfg.host is None

    def test_port_coerces_from_string(self):
        # ${POSTGRES_..._PORT} resolves to a string from the environment.
        from dbprofile.config import ConnectionConfig
        cfg = ConnectionConfig(dialect="postgres", host="localhost",
                               database="cfdb", port="5432")
        assert cfg.port == 5432

    def test_postgresql_spelling_validates_the_same(self):
        from dbprofile.config import ConnectionConfig
        with pytest.raises(Exception, match="host"):
            ConnectionConfig(dialect="postgresql", database="cfdb")


# ── Notebook template branches ──────────────────────────────────────────────


def _nb_cfg(sslmode=None):
    return SimpleNamespace(
        connection=SimpleNamespace(dialect="postgres", host="localhost", port=5432,
                                   database="cfdb", user="analyst", sslmode=sslmode),
        scope=SimpleNamespace(database="cfdb", dataset=None, project=None,
                              schemas=["public"]),
    )


class TestS01SetupPostgres:
    def test_setup_cell_uses_psycopg(self):
        from dbprofile.notebook.sections.s01_setup import _build_setup_source
        src = _build_setup_source(cfg=_nb_cfg(), schema_name="public",
                                  connector_type="postgres")
        assert "import psycopg" in src
        assert "psycopg.connect(" in src
        # No connector cruft from other dialects
        assert "snowflake.connector" not in src
        assert "import duckdb" not in src
        assert "import sqlite3" not in src

    def test_password_is_never_baked_into_the_notebook(self):
        from dbprofile.notebook.sections.s01_setup import _build_setup_source
        src = _build_setup_source(cfg=_nb_cfg(), schema_name="public",
                                  connector_type="postgres")
        assert "PGPASSWORD" in src
        assert "getpass.getpass" in src

    def test_non_secret_parts_are_inline(self):
        from dbprofile.notebook.sections.s01_setup import _build_setup_source
        src = _build_setup_source(cfg=_nb_cfg(), schema_name="public",
                                  connector_type="postgres")
        assert "HOST     = 'localhost'" in src
        assert "PORT     = 5432" in src
        assert "DATABASE = 'cfdb'" in src

    def test_session_is_read_only_with_pinned_search_path(self):
        from dbprofile.notebook.sections.s01_setup import _build_setup_source
        src = _build_setup_source(cfg=_nb_cfg(), schema_name="public",
                                  connector_type="postgres")
        assert "_conn.read_only = True" in src
        assert "search_path" in src

    def test_sslmode_emitted_only_when_configured(self):
        from dbprofile.notebook.sections.s01_setup import _build_setup_source
        without = _build_setup_source(cfg=_nb_cfg(), schema_name="public",
                                      connector_type="postgres")
        assert "sslmode" not in without
        with_ssl = _build_setup_source(cfg=_nb_cfg(sslmode="require"),
                                       schema_name="public",
                                       connector_type="postgres")
        assert "sslmode  = 'require'" in with_ssl

    def test_sql_helper_returns_a_dataframe(self):
        from dbprofile.notebook.sections.s01_setup import _build_setup_source
        src = _build_setup_source(cfg=_nb_cfg(), schema_name="public",
                                  connector_type="postgres")
        assert "dict_row" in src
        assert "pd.DataFrame(cur.fetchall())" in src


class TestS02Postgres:
    def test_sample_clause_has_no_percent_keyword(self):
        from dbprofile.notebook.sections.s02_data_gather import _sample_clause
        assert _sample_clause("postgres", 15.0) == "TABLESAMPLE BERNOULLI (15.00)"
        assert _sample_clause("postgres", 100.0) == ""

    def test_table_ref_is_quoted(self):
        from dbprofile.notebook.sections.s02_data_gather import _table_ref
        ref = _table_ref(connector_type="postgres", table="raw_games",
                         schema_name="public", cfg=_nb_cfg())
        assert ref == '"public"."raw_games"'

    def test_date_trunc_uses_standard_signature(self):
        from dbprofile.notebook.sections.s02_data_gather import _date_trunc_day
        assert _date_trunc_day("postgres", "kickoff") == "DATE_TRUNC('day', kickoff)"


# ── Integration (live server) ───────────────────────────────────────────────


def _live_connector() -> PostgresConnector | None:
    """Build a connector against a real Postgres, or None if unavailable."""
    from dotenv import load_dotenv
    load_dotenv()

    dsn = os.environ.get("PGPROFILE_TEST_DSN")
    try:
        if dsn:
            return PostgresConnector(dsn=dsn)
        host = os.environ["POSTGRES_NCAA_FOOTBALL_HOST"]
        return PostgresConnector(
            host=host,
            port=os.environ.get("POSTGRES_NCAA_FOOTBALL_PORT"),
            database=os.environ["POSTGRES_NCAA_FOOTBALL_DATABASE"],
            user=os.environ["POSTGRES_NCAA_FOOTBALL_USER"],
            password=os.environ.get("POSTGRES_NCAA_FOOTBALL_PASSWORD"),
        )
    except Exception:
        return None


@pytest.fixture(scope="module")
def live():
    c = _live_connector()
    if c is None:
        pytest.skip("no reachable Postgres — set PGPROFILE_TEST_DSN to run these")
    yield c
    c.close()


def _has_kind(cols, *fragments) -> bool:
    return any(any(f in c["data_type"] for f in fragments) for c in cols)


@pytest.fixture(scope="module")
def live_table(live):
    """A real table plus its columns, so the SQL tests have something to hit.

    Prefers a table carrying both a numeric and a date column so the
    percentile and date-spine tests actually run instead of skipping;
    falls back to the first table found.
    """
    first = None
    for schema in live.get_schemas():
        for table in live.get_tables(schema):
            cols = live.get_columns(table, schema)
            if not cols:
                continue
            if first is None:
                first = (schema, table, cols)
            if (_has_kind(cols, "int", "numeric", "double", "real")
                    and _has_kind(cols, "date", "timestamp")):
                return schema, table, cols
    if first is not None:
        return first
    pytest.skip("connected, but the database has no tables to profile")


class TestLiveQueries:
    def test_execute_returns_dicts(self, live):
        assert live.execute("SELECT 1 AS x")[0]["x"] == 1

    def test_get_schemas_excludes_pg_internals(self, live):
        schemas = live.get_schemas()
        assert schemas
        assert not [s for s in schemas if s.startswith("pg_")]
        assert "information_schema" not in schemas

    def test_get_columns_has_the_required_keys(self, live_table):
        _, _, cols = live_table
        assert cols
        for key in ("name", "data_type", "is_nullable", "ordinal_position"):
            assert key in cols[0]
        assert isinstance(cols[0]["is_nullable"], bool)

    def test_sampled_count_runs(self, live, live_table):
        schema, table, _ = live_table
        ref = live.qualified_table(table, schema)
        rows = live.execute(f"SELECT COUNT(*) AS n FROM {ref} {live.sample_clause(0.15)}")
        assert rows[0]["n"] >= 0

    def test_percentile_sql_runs(self, live, live_table):
        schema, table, cols = live_table
        numeric = [c["name"] for c in cols
                   if any(t in c["data_type"] for t in ("int", "numeric", "double", "real"))]
        if not numeric:
            pytest.skip("no numeric column in the sample table")
        ref = live.qualified_table(table, schema)
        rows = live.execute(live.percentile_sql(numeric[0], ref, [0.25, 0.5, 0.75]))
        assert set(rows[0]) == {"p25", "p50", "p75"}

    def test_regex_match_runs(self, live, live_table):
        schema, table, cols = live_table
        text = [c["name"] for c in cols if c["data_type"] in ("text", "character varying")]
        if not text:
            pytest.skip("no text column in the sample table")
        ref = live.qualified_table(table, schema)
        expr = live.regex_match(text[0], "^[A-Za-z]")
        assert live.execute(f"SELECT COUNT(*) AS n FROM {ref} WHERE {expr}")[0]["n"] >= 0

    def test_date_spine_fills_gaps(self, live, live_table):
        schema, table, cols = live_table
        dates = [c["name"] for c in cols
                 if "date" in c["data_type"] or "timestamp" in c["data_type"]]
        if not dates:
            pytest.skip("no date column in the sample table")
        ref = live.qualified_table(table, schema)
        rows = live.execute(
            live.generate_date_spine("2015-09-01", "2015-09-10", dates[0], ref)
        )
        assert len(rows) == 10          # every day present, gaps included
        assert all(r["n"] >= 0 for r in rows)

    def test_writes_are_blocked(self, live):
        import psycopg

        # ReadOnlySqlTransaction when the session flag catches it first,
        # InsufficientPrivilege when the role simply lacks CREATE. Either
        # way the write does not land.
        with pytest.raises((psycopg.errors.ReadOnlySqlTransaction,
                            psycopg.errors.InsufficientPrivilege)):
            live.execute("CREATE TABLE dbprofile_readonly_probe (x int)")

    def test_session_is_autocommit(self, live):
        assert live._conn.autocommit is True

    def test_an_error_does_not_poison_the_session(self, live):
        """Without autocommit, Postgres aborts the whole transaction on the
        first error and every later query fails. One bad check must not take
        the rest of the run down with it."""
        import psycopg

        with pytest.raises(psycopg.errors.UndefinedTable):
            live.execute("SELECT * FROM dbprofile_no_such_table")
        assert live.execute("SELECT 1 AS x")[0]["x"] == 1


# ── Dialect-specific casts ──────────────────────────────────────────────────


class TestCastToString:
    def test_uses_varchar_not_string(self, offline):
        # Postgres has no STRING type — the base default would be a hard error.
        assert offline.cast_to_string("kickoff") == "CAST(kickoff AS VARCHAR)"

    def test_date_sentinel_cast_runs_live(self, live, live_table):
        schema, table, cols = live_table
        dates = [c["name"] for c in cols
                 if "date" in c["data_type"] or "timestamp" in c["data_type"]]
        if not dates:
            pytest.skip("no date column in the sample table")
        ref = live.qualified_table(table, schema)
        expr = live.cast_to_string(dates[0])
        rows = live.execute(
            f"SELECT SUM(CASE WHEN {expr} = '9999-12-31' THEN 1 ELSE 0 END) AS n FROM {ref}"
        )
        assert rows[0]["n"] is not None


# ── Generated notebook must be valid Python ─────────────────────────────────


class TestGeneratedCellsCompile:
    """The Postgres table ref is itself double-quoted ("public"."games"), so
    any cell that embeds it in a Python string literal has to quote it
    correctly or the notebook ships with a SyntaxError."""

    def test_sample_df_cell_parses(self):
        import ast

        from dbprofile.notebook.sections.s02_data_gather import (
            _sample_df_source,
            _table_ref,
        )
        ref = _table_ref(connector_type="postgres", table="raw_teams",
                         schema_name="public", cfg=_nb_cfg())
        src = _sample_df_source(
            table_ref=ref,
            sample_clause="TABLESAMPLE BERNOULLI (15.00)",
            sample_pct=15.0,
            row_count=100,
        )
        ast.parse(src)                       # raises SyntaxError on failure
        assert 'TABLE_REF = \'"public"."raw_teams"\'' in src

    def test_daily_df_cell_parses(self):
        import ast

        from dbprofile.notebook.sections.s02_data_gather import (
            _daily_df_source,
            _table_ref,
        )
        ref = _table_ref(connector_type="postgres", table="raw_games",
                         schema_name="public", cfg=_nb_cfg())
        src = _daily_df_source(table_ref=ref, date_col="kickoff",
                               connector_type="postgres")
        ast.parse(src)
