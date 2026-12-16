"""Database connector abstraction.

Each dialect subclass handles:
  - Connection setup
  - information_schema queries (column discovery)
  - Dialect-specific SQL rendering (sampling, percentiles, regex, date_trunc, gap detection)
  - Query execution returning list[dict]

Factory function `get_connector(config)` returns the right subclass.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from dbprofile.config import ProfileConfig

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Abstract base
# ---------------------------------------------------------------------------

class BaseConnector(ABC):
    """Common interface every dialect connector must implement."""

    dialect: str  # set in each subclass
    sample_method: str = "bernoulli"  # set by get_connector() from config.checks.sample_method

    @abstractmethod
    def execute(self, sql: str) -> list[dict[str, Any]]:
        """Run a SQL string and return rows as a list of dicts."""

    @abstractmethod
    def get_columns(self, table: str, schema: str) -> list[dict[str, Any]]:
        """Return column metadata for a table.

        Each dict must have at minimum:
          name, data_type, is_nullable (bool), ordinal_position (int)
        """

    @abstractmethod
    def get_tables(self, schema: str) -> list[str]:
        """Return all table names in the given schema/dataset."""

    # ------------------------------------------------------------------
    # Dialect SQL helpers — subclasses override as needed
    # ------------------------------------------------------------------

    def qualified_table(self, table: str, schema: str, project: str | None = None) -> str:
        """Return the fully-qualified table reference for use in SQL."""
        return f"{schema}.{table}"

    def sample_clause(self, sample_rate: float) -> str:
        """Return a TABLESAMPLE clause, or empty string for sample_rate >= 1.0.

        Method controlled by self.sample_method (set from config.checks.sample_method):
          bernoulli — row-level probability sampling (default)
          system    — block-level sampling (faster on large tables)
        """
        if sample_rate >= 1.0:
            return ""
        pct = sample_rate * 100
        if self.sample_method == "system":
            return f"TABLESAMPLE SYSTEM ({pct:.2f} PERCENT)"
        return f"TABLESAMPLE BERNOULLI ({pct:.2f} PERCENT)"

    def date_trunc_day(self, col: str) -> str:
        """Truncate a timestamp column to day precision."""
        return f"DATE_TRUNC('day', {col})"

    def percentile_sql(self, col: str, table_ref: str, percentiles: list[float]) -> str:
        """Return a SELECT that yields one column per percentile as p25, p50, etc."""
        select_parts = [
            f"PERCENTILE_CONT({p}) WITHIN GROUP (ORDER BY {col}) AS p{int(p * 100)}"
            for p in percentiles
        ]
        return f"SELECT {', '.join(select_parts)} FROM {table_ref}"

    def cast_to_string(self, col: str) -> str:
        """Cast a column to text for string comparisons (e.g. date sentinels)."""
        # STRING is accepted by BigQuery, Snowflake, DuckDB and SQLite.
        # Postgres is the odd one out and overrides this.
        return f"CAST({col} AS STRING)"

    def regex_match(self, col: str, pattern: str) -> str:
        """Return a SQL expression that is TRUE when col matches pattern."""
        # Default: Postgres/DuckDB syntax
        return f"{col} ~ '{pattern}'"

    def regex_not_match(self, col: str, pattern: str) -> str:
        """Return a SQL expression that is TRUE when col does NOT match pattern."""
        return f"NOT ({self.regex_match(col, pattern)})"

    def generate_date_spine(self, start: str, end: str, date_col: str, table_ref: str) -> str:
        """Return SQL producing (date, count) rows including zero-count gap days."""
        # Default: Postgres / DuckDB generate_series
        return f"""
WITH date_spine AS (
  SELECT d::date AS d
  FROM generate_series('{start}'::date, '{end}'::date, INTERVAL '1 day') AS gs(d)
),
daily AS (
  SELECT {self.date_trunc_day(date_col)}::date AS d, COUNT(*) AS n
  FROM {table_ref}
  GROUP BY 1
)
SELECT ds.d, COALESCE(daily.n, 0) AS n
FROM date_spine ds
LEFT JOIN daily ON ds.d = daily.d
ORDER BY 1
"""

    def get_schemas(self) -> list[str]:
        """Return all user-visible schema names. Override in connectors that support it."""
        return ["public"]

    def close(self) -> None:
        """Release any resources held by the connector."""


# ---------------------------------------------------------------------------
# DuckDB connector (used for tests and local profiling)
# ---------------------------------------------------------------------------

class DuckDBConnector(BaseConnector):
    dialect = "duckdb"

    def __init__(self, conn=None, database_path: str | None = None):
        """Accept an existing duckdb connection (for tests), a file path,
        or create an in-memory one."""
        import duckdb

        if conn is not None:
            self._conn = conn
        elif database_path:
            self._conn = duckdb.connect(database_path)
        else:
            self._conn = duckdb.connect(":memory:")

    def execute(self, sql: str) -> list[dict[str, Any]]:
        result = self._conn.execute(sql)
        cols = [desc[0] for desc in result.description]
        return [dict(zip(cols, row)) for row in result.fetchall()]

    def get_columns(self, table: str, schema: str) -> list[dict[str, Any]]:
        sql = f"""
SELECT column_name AS name,
       data_type,
       is_nullable = 'YES' AS is_nullable,
       ordinal_position
FROM information_schema.columns
WHERE table_name = '{table}'
  AND table_schema = '{schema}'
ORDER BY ordinal_position
"""
        return self.execute(sql)

    def get_tables(self, schema: str) -> list[str]:
        rows = self.execute(
            f"SELECT table_name FROM information_schema.tables "
            f"WHERE table_schema = '{schema}' AND table_type = 'BASE TABLE'"
        )
        return [r["table_name"] for r in rows]

    def sample_clause(self, sample_rate: float) -> str:
        if sample_rate >= 1.0:
            return ""
        pct = sample_rate * 100
        method = "SYSTEM" if self.sample_method == "system" else "BERNOULLI"
        return f"USING SAMPLE {pct:.2f} PERCENT ({method})"

    def close(self) -> None:
        self._conn.close()


# ---------------------------------------------------------------------------
# SQLite connector (local-file dialect — no auth, single "main" schema)
# ---------------------------------------------------------------------------

class SQLiteConnector(BaseConnector):
    """Profile a SQLite .db / .sqlite file via the stdlib sqlite3 module.

    Local-file dialect like DuckDB but with several SQL-feature gaps that
    require overriding the BaseConnector defaults:

      - No TABLESAMPLE → sample_clause() always returns "" (full scan).
        SQLite is local + typically small; sampling buys little.
      - No DATE_TRUNC  → use the built-in DATE(col) function.
      - No PERCENTILE_CONT → window-function workaround using ROW_NUMBER()
        over the ordered column. Requires SQLite 3.25+ (Python 3.11 ships
        with SQLite 3.40+, so safe on modern Pythons).
      - REGEXP is reserved syntax but no implementation by default →
        register a Python function via conn.create_function('regexp', 2, …).
      - No generate_series → recursive CTE for the date spine.
      - No schemas (only the implicit "main") → get_schemas() returns
        ["main"]; get_tables ignores the schema arg.
    """
    dialect = "sqlite"

    def __init__(self, conn=None, database_path: str | None = None):
        """Accept an open sqlite3.Connection (for tests), a file path,
        or create an in-memory DB."""
        import re as _re
        import sqlite3

        if conn is not None:
            self._conn = conn
        elif database_path:
            # Open read-only via URI so we can never accidentally mutate
            # the analyst's source data.
            uri = f"file:{database_path}?mode=ro"
            self._conn = sqlite3.connect(uri, uri=True)
        else:
            self._conn = sqlite3.connect(":memory:")

        # Return rows as dicts via sqlite3.Row.
        self._conn.row_factory = sqlite3.Row

        # Register a Python-side REGEXP function so SQL like `col REGEXP '…'`
        # works for FormatValidationCheck.
        def _regexp(pattern: str, value) -> int:
            if value is None:
                return 0
            try:
                return 1 if _re.search(pattern, str(value)) else 0
            except _re.error:
                return 0

        self._conn.create_function("regexp", 2, _regexp)

    # ── Required abstract methods ────────────────────────────────────────

    def execute(self, sql: str) -> list[dict[str, Any]]:
        cur = self._conn.execute(sql)
        return [dict(row) for row in cur.fetchall()]

    def get_columns(self, table: str, schema: str) -> list[dict[str, Any]]:
        # PRAGMA returns (cid, name, type, notnull, dflt_value, pk)
        rows = self.execute(f"PRAGMA table_info({table})")
        return [
            {
                "name": r["name"],
                "data_type": r["type"] or "",      # SQLite columns may have no declared type
                "is_nullable": not bool(r["notnull"]),
                "ordinal_position": r["cid"],
            }
            for r in rows
        ]

    def get_tables(self, schema: str) -> list[str]:
        # Filter out sqlite_* internal tables (sqlite_sequence, sqlite_master, …)
        rows = self.execute(
            "SELECT name FROM sqlite_master "
            "WHERE type = 'table' AND name NOT LIKE 'sqlite_%' "
            "ORDER BY name"
        )
        return [r["name"] for r in rows]

    def get_schemas(self) -> list[str]:
        # SQLite has only the implicit 'main' schema (ATTACH adds more,
        # but we don't use it). Hardcoded so the orchestrator's discovery
        # path doesn't need a special case.
        return ["main"]

    # ── Dialect-specific SQL overrides ───────────────────────────────────

    def qualified_table(self, table: str, schema: str, project: str | None = None) -> str:
        # SQLite has no schema namespacing for the default DB — bare table
        # names are unambiguous.
        return table

    def sample_clause(self, sample_rate: float) -> str:
        # SQLite has no TABLESAMPLE. Local-file DBs are usually small
        # enough that full scans are fine; sampling adds noise without
        # meaningful speed-up.
        return ""

    def date_trunc_day(self, col: str) -> str:
        return f"DATE({col})"

    def percentile_sql(self, col: str, table_ref: str, percentiles: list[float]) -> str:
        """Approximate percentiles via ROW_NUMBER + COUNT window functions.

        SQLite lacks PERCENTILE_CONT, but row N of a sorted set where
        N = round(p * total) gives the p-th percentile (nearest-rank
        method, no interpolation). Wraps everything in a CTE so each
        percentile is one subquery against the same ordering.
        """
        bits = []
        for p in percentiles:
            label = f"p{int(p * 100)}"
            bits.append(
                f"(SELECT v FROM ordered "
                f"WHERE rn = MAX(1, CAST({p} * total AS INTEGER))) AS {label}"
            )
        select_clause = ",\n  ".join(bits)
        return (
            f"WITH ordered AS (\n"
            f"  SELECT {col} AS v,\n"
            f"         ROW_NUMBER() OVER (ORDER BY {col}) AS rn,\n"
            f"         COUNT(*) OVER () AS total\n"
            f"  FROM {table_ref}\n"
            f"  WHERE {col} IS NOT NULL\n"
            f")\n"
            f"SELECT\n  {select_clause}\nFROM ordered LIMIT 1"
        )

    def regex_match(self, col: str, pattern: str) -> str:
        # Uses the REGEXP function we registered in __init__.
        # Escape single quotes in the pattern so the literal is valid SQL.
        safe = pattern.replace("'", "''")
        return f"{col} REGEXP '{safe}'"

    def generate_date_spine(self, start: str, end: str, date_col: str, table_ref: str) -> str:
        # Recursive CTE — SQLite doesn't have generate_series.
        return f"""
WITH RECURSIVE date_spine(d) AS (
  SELECT DATE('{start}')
  UNION ALL
  SELECT DATE(d, '+1 day') FROM date_spine WHERE d < DATE('{end}')
),
daily AS (
  SELECT {self.date_trunc_day(date_col)} AS d, COUNT(*) AS n
  FROM {table_ref}
  GROUP BY 1
)
SELECT ds.d, COALESCE(daily.n, 0) AS n
FROM date_spine ds
LEFT JOIN daily ON ds.d = daily.d
ORDER BY 1
"""

    def close(self) -> None:
        self._conn.close()


# ---------------------------------------------------------------------------
# BigQuery connector (primary production dialect)
# ---------------------------------------------------------------------------

class BigQueryConnector(BaseConnector):
    dialect = "bigquery"

    def __init__(self, project: str, dataset: str, credentials_path: str | None = None,
                 source_project: str | None = None):
        from google.auth import default as google_auth_default
        from google.cloud import bigquery
        from google.oauth2 import service_account

        # billing project (your GCP project)
        self.project = project
        # data project (e.g. bigquery-public-data)
        self.source_project = source_project or project
        self.dataset = dataset

        creds_file = credentials_path
        if creds_file and Path(creds_file).exists():
            credentials = service_account.Credentials.from_service_account_file(
                creds_file,
                scopes=["https://www.googleapis.com/auth/bigquery"],
            )
            logger.info("BigQuery: using service account key file")
        else:
            credentials, _ = google_auth_default(
                scopes=["https://www.googleapis.com/auth/bigquery"]
            )
            logger.info("BigQuery: using Application Default Credentials")

        self._client = bigquery.Client(project=project, credentials=credentials)
        self._total_bytes: int = 0

    # -- query execution --------------------------------------------------

    def execute(self, sql: str, dry_run: bool = False) -> list[dict[str, Any]]:
        from google.cloud import bigquery

        job_config = bigquery.QueryJobConfig(dry_run=dry_run)
        job = self._client.query(sql, job_config=job_config)

        if dry_run:
            gb = (job.total_bytes_processed or 0) / 1e9
            cost = gb * 6.25 / 1000  # $6.25 per TB
            logger.info(f"  DRY RUN: {gb:.3f} GB estimated (${cost:.4f})")
            return []

        results = job.result()
        bytes_proc = job.total_bytes_processed or 0
        self._total_bytes += bytes_proc
        gb = bytes_proc / 1e9
        logger.debug(f"  {gb:.3f} GB scanned")

        return [dict(row) for row in results]

    @property
    def total_bytes(self) -> int:
        return self._total_bytes

    @property
    def total_cost_usd(self) -> float:
        return (self._total_bytes / 1e12) * 6.25

    # -- column / table discovery -----------------------------------------

    def get_columns(self, table: str, schema: str) -> list[dict[str, Any]]:
        sql = f"""
SELECT column_name AS name,
       data_type,
       is_nullable = 'YES' AS is_nullable,
       ordinal_position
FROM `{self.source_project}.{schema}`.INFORMATION_SCHEMA.COLUMNS
WHERE table_name = '{table}'
ORDER BY ordinal_position
"""
        return self.execute(sql)

    def get_tables(self, schema: str) -> list[str]:
        rows = self.execute(
            f"SELECT table_name FROM `{self.source_project}.{schema}`.INFORMATION_SCHEMA.TABLES "
            f"WHERE table_type = 'BASE TABLE'"
        )
        return [r["table_name"] for r in rows]

    # -- dialect overrides ------------------------------------------------

    def qualified_table(self, table: str, schema: str, project: str | None = None) -> str:
        proj = project or self.project
        return f"`{proj}.{schema}.{table}`"

    def sample_clause(self, sample_rate: float) -> str:
        if sample_rate >= 1.0:
            return ""
        pct = sample_rate * 100
        return f"TABLESAMPLE SYSTEM ({pct:.2f} PERCENT)"

    def date_trunc_day(self, col: str) -> str:
        return f"DATE_TRUNC({col}, DAY)"

    def percentile_sql(self, col: str, table_ref: str, percentiles: list[float]) -> str:
        # BigQuery percentile_cont requires window function form.
        # LIMIT must be on the outer query — BigQuery disallows LIMIT inside
        # a subquery that contains window functions.
        select_parts = [
            f"PERCENTILE_CONT({col}, {p}) OVER () AS p{int(p * 100)}"
            for p in percentiles
        ]
        inner = f"SELECT {', '.join(select_parts)} FROM {table_ref}"
        return f"SELECT * FROM ({inner}) LIMIT 1"

    def regex_match(self, col: str, pattern: str) -> str:
        escaped = pattern.replace("'", "\\'")
        return f"REGEXP_CONTAINS({col}, r'{escaped}')"

    def regex_not_match(self, col: str, pattern: str) -> str:
        return f"NOT {self.regex_match(col, pattern)}"

    def generate_date_spine(self, start: str, end: str, date_col: str, table_ref: str) -> str:
        return f"""
WITH date_spine AS (
  SELECT d
  FROM UNNEST(
    GENERATE_DATE_ARRAY(DATE '{start}', DATE '{end}', INTERVAL 1 DAY)
  ) AS d
),
daily AS (
  SELECT DATE({date_col}) AS d, COUNT(*) AS n
  FROM {table_ref}
  GROUP BY 1
)
SELECT ds.d, COALESCE(daily.n, 0) AS n
FROM date_spine ds
LEFT JOIN daily ON ds.d = daily.d
ORDER BY 1
"""

    def close(self) -> None:
        self._client.close()


# ---------------------------------------------------------------------------
# Snowflake connector
# ---------------------------------------------------------------------------

class SnowflakeConnector(BaseConnector):
    dialect = "snowflake"

    def __init__(
        self,
        account: str,
        user: str,
        database: str,
        warehouse: str | None = None,
        role: str | None = None,
        password: str | None = None,
        private_key_path: str | None = None,
        private_key_passphrase: str | None = None,
    ):
        import snowflake.connector

        self._database = database
        self._warehouse = warehouse

        connect_kwargs: dict = {
            "account": account,
            "user": user,
            "database": database,
        }
        if warehouse:
            connect_kwargs["warehouse"] = warehouse
        if role:
            connect_kwargs["role"] = role

        if private_key_path:
            connect_kwargs["private_key"] = self._load_private_key(
                private_key_path, private_key_passphrase
            )
        elif password:
            connect_kwargs["password"] = password

        self._conn = snowflake.connector.connect(**connect_kwargs)
        logger.info(f"Snowflake: connected to {account}/{database}")

    @staticmethod
    def _load_private_key(path: str, passphrase: str | None) -> bytes:
        from cryptography.hazmat.backends import default_backend
        from cryptography.hazmat.primitives import serialization

        with open(path, "rb") as f:
            private_key = serialization.load_pem_private_key(
                f.read(),
                password=passphrase.encode() if passphrase else None,
                backend=default_backend(),
            )
        return private_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

    def execute(self, sql: str) -> list[dict[str, Any]]:
        import snowflake.connector
        cursor = self._conn.cursor(snowflake.connector.DictCursor)
        cursor.execute(sql)
        # Snowflake returns uppercase keys — normalize to lowercase for consistency
        return [{k.lower(): v for k, v in row.items()} for row in cursor.fetchall()]

    def get_schemas(self) -> list[str]:
        rows = self.execute(
            f"SELECT schema_name FROM {self._database}.INFORMATION_SCHEMA.SCHEMATA "
            f"WHERE schema_name != 'INFORMATION_SCHEMA' ORDER BY schema_name"
        )
        return [r["schema_name"] for r in rows]

    def get_columns(self, table: str, schema: str) -> list[dict[str, Any]]:
        sql = f"""
SELECT column_name AS name,
       data_type,
       (is_nullable = 'YES') AS is_nullable,
       ordinal_position
FROM {self._database}.INFORMATION_SCHEMA.COLUMNS
WHERE table_schema = '{schema.upper()}'
  AND table_name   = '{table.upper()}'
ORDER BY ordinal_position
"""
        return self.execute(sql)

    def get_tables(self, schema: str) -> list[str]:
        rows = self.execute(
            f"SELECT table_name FROM {self._database}.INFORMATION_SCHEMA.TABLES "
            f"WHERE table_schema = '{schema.upper()}' AND table_type = 'BASE TABLE'"
        )
        return [r["table_name"] for r in rows]

    # -- dialect overrides ------------------------------------------------

    def qualified_table(self, table: str, schema: str, project: str | None = None) -> str:
        return f"{self._database}.{schema}.{table}"

    def sample_clause(self, sample_rate: float) -> str:
        if sample_rate >= 1.0:
            return ""
        pct = sample_rate * 100
        if self.sample_method == "system":
            return f"SAMPLE SYSTEM ({pct:.2f})"
        return f"SAMPLE BERNOULLI ({pct:.2f})"

    def date_trunc_day(self, col: str) -> str:
        return f"DATE_TRUNC('DAY', {col})"

    def percentile_sql(self, col: str, table_ref: str, percentiles: list[float]) -> str:
        # Snowflake uses standard ANSI PERCENTILE_CONT syntax
        select_parts = [
            f"PERCENTILE_CONT({p}) WITHIN GROUP (ORDER BY {col}) AS p{int(p * 100)}"
            for p in percentiles
        ]
        return f"SELECT {', '.join(select_parts)} FROM {table_ref}"

    def regex_match(self, col: str, pattern: str) -> str:
        escaped = pattern.replace("'", "\\'")
        return f"RLIKE({col}, '{escaped}')"

    def regex_not_match(self, col: str, pattern: str) -> str:
        return f"NOT {self.regex_match(col, pattern)}"

    def generate_date_spine(self, start: str, end: str, date_col: str, table_ref: str) -> str:
        # Snowflake has no generate_series — use GENERATOR with SEQ4()
        return f"""
WITH date_spine AS (
  SELECT DATEADD(DAY, SEQ4(), '{start}'::DATE) AS d
  FROM TABLE(GENERATOR(ROWCOUNT => DATEDIFF('day', '{start}'::DATE, '{end}'::DATE) + 1))
),
daily AS (
  SELECT DATE_TRUNC('DAY', {date_col})::DATE AS d, COUNT(*) AS n
  FROM {table_ref}
  GROUP BY 1
)
SELECT ds.d, COALESCE(daily.n, 0) AS n
FROM date_spine ds
LEFT JOIN daily ON ds.d = daily.d
ORDER BY 1
"""

    def close(self) -> None:
        self._conn.close()


# ---------------------------------------------------------------------------
# PostgreSQL connector
# ---------------------------------------------------------------------------

class PostgresConnector(BaseConnector):
    """Profile a PostgreSQL database via psycopg 3.

    The BaseConnector defaults were written against Postgres syntax, so this
    class needs far fewer overrides than the other dialects. Inherited as-is:

      - percentile_sql   PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY col)
      - generate_date_spine  generate_series(...) + LEFT JOIN
      - date_trunc_day   DATE_TRUNC('day', col)
      - regex_not_match  NOT (col ~ '...')

    Overridden:
      - sample_clause    Postgres spells it TABLESAMPLE BERNOULLI (5.00) —
                         no PERCENT keyword, unlike BigQuery.
      - qualified_table  double-quoted schema.table so mixed-case identifiers
                         survive Postgres's lowercase folding.
      - regex_match      same `~` operator as the base, but escapes single
                         quotes in the pattern.
      - get_schemas      filters out pg_catalog / information_schema / pg_toast.

    The session is opened read-only so profiling can never mutate the
    analyst's source data — same guarantee as the DuckDB and SQLite
    connectors.
    """
    dialect = "postgres"

    def __init__(
        self,
        host: str | None = None,
        port: int | str | None = None,
        database: str | None = None,
        user: str | None = None,
        password: str | None = None,
        sslmode: str | None = None,
        dsn: str | None = None,
        conn=None,
    ):
        """Accept an open psycopg connection (for tests), a full DSN/connection
        URI, or discrete host/port/database/user/password parts."""
        self._database = database

        if conn is not None:
            self._conn = conn
        else:
            import psycopg

            if dsn:
                self._conn = psycopg.connect(dsn)
            else:
                connect_kwargs: dict = {
                    "host": host,
                    "dbname": database,
                    "user": user,
                    "password": password,
                }
                if port:
                    connect_kwargs["port"] = int(port)
                if sslmode:
                    connect_kwargs["sslmode"] = sslmode
                # Drop unset keys so libpq falls back to its own defaults
                # (PGHOST, ~/.pgpass, unix socket, etc.).
                connect_kwargs = {k: v for k, v in connect_kwargs.items() if v is not None}
                self._conn = psycopg.connect(**connect_kwargs)

        # Autocommit so each statement stands alone. Without it psycopg wraps
        # everything in one implicit transaction, and Postgres poisons that
        # transaction after the first error — every later query then fails
        # with "current transaction is aborted" even though it is perfectly
        # valid. The orchestrator expects one bad check to be survivable, the
        # way it is on the autocommit-style connectors.
        try:
            self._conn.autocommit = True
        except Exception as exc:  # pragma: no cover - pooler-dependent
            logger.debug(f"Postgres: could not enable autocommit ({exc})")

        # Read-only session — profiling is a pure read workload, and this
        # makes an accidental write impossible rather than merely unlikely.
        try:
            self._conn.read_only = True
        except Exception as exc:  # pragma: no cover - pooler-dependent
            logger.debug(f"Postgres: could not set read_only session ({exc})")

        if self._database is None:
            try:
                self._database = self.execute("SELECT current_database() AS db")[0]["db"]
            except Exception:  # pragma: no cover - defensive
                pass

        logger.info(f"Postgres: connected to {host or dsn or 'local'}/{self._database}")

    # ── Required abstract methods ────────────────────────────────────────

    def execute(self, sql: str) -> list[dict[str, Any]]:
        from psycopg.rows import dict_row

        with self._conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql)
            if cur.description is None:   # statement returned no result set
                return []
            return list(cur.fetchall())

    def get_columns(self, table: str, schema: str) -> list[dict[str, Any]]:
        sql = f"""
SELECT column_name AS name,
       data_type,
       (is_nullable = 'YES') AS is_nullable,
       ordinal_position
FROM information_schema.columns
WHERE table_schema = {_pg_literal(schema)}
  AND table_name   = {_pg_literal(table)}
ORDER BY ordinal_position
"""
        return self.execute(sql)

    def get_tables(self, schema: str) -> list[str]:
        # BASE TABLE only, matching the other connectors. Views are excluded
        # deliberately: Postgres rejects TABLESAMPLE against a view, so a
        # sampled run would fail on them.
        rows = self.execute(
            "SELECT table_name FROM information_schema.tables "
            f"WHERE table_schema = {_pg_literal(schema)} "
            "AND table_type = 'BASE TABLE' "
            "ORDER BY table_name"
        )
        return [r["table_name"] for r in rows]

    def get_schemas(self) -> list[str]:
        rows = self.execute(
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name NOT IN ('information_schema') "
            "AND schema_name NOT LIKE 'pg\\_%' "
            "ORDER BY schema_name"
        )
        return [r["schema_name"] for r in rows]

    # ── Dialect-specific SQL overrides ───────────────────────────────────

    def qualified_table(self, table: str, schema: str, project: str | None = None) -> str:
        # Quote both parts: Postgres folds unquoted identifiers to lowercase,
        # so a table created as "GameStats" is unreachable without quotes.
        return f'"{schema}"."{table}"'

    def sample_clause(self, sample_rate: float) -> str:
        if sample_rate >= 1.0:
            return ""
        pct = sample_rate * 100
        # Postgres takes a bare numeric argument — "PERCENT" is a syntax error.
        if self.sample_method == "system":
            return f"TABLESAMPLE SYSTEM ({pct:.2f})"
        return f"TABLESAMPLE BERNOULLI ({pct:.2f})"

    def cast_to_string(self, col: str) -> str:
        # Postgres has no STRING type — that spelling is a hard error.
        return f"CAST({col} AS VARCHAR)"

    def regex_match(self, col: str, pattern: str) -> str:
        # POSIX regex operator. Escape single quotes so the literal stays valid.
        safe = pattern.replace("'", "''")
        return f"{col} ~ '{safe}'"

    def close(self) -> None:
        self._conn.close()


def _pg_literal(value: str) -> str:
    """Render a Python string as a single-quoted Postgres literal.

    Identifier names reach the information_schema queries from config and
    catalog reads rather than end users, but doubling embedded quotes keeps
    the generated SQL valid for odd-but-legal names.
    """
    return "'" + value.replace("'", "''") + "'"


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------

def get_connector(config: "ProfileConfig") -> BaseConnector:
    """Return the appropriate connector for the configured dialect."""
    dialect = config.connection.dialect.lower()

    if dialect == "duckdb":
        connector: BaseConnector = DuckDBConnector(database_path=config.connection.database_path)

    elif dialect == "sqlite":
        connector = SQLiteConnector(database_path=config.connection.database_path)

    elif dialect == "bigquery":
        connector = BigQueryConnector(
            project=config.connection.project,
            dataset=config.scope.dataset,
            credentials_path=config.connection.credentials_path,
            source_project=config.scope.project,
        )

    elif dialect == "snowflake":
        connector = SnowflakeConnector(
            account=config.connection.account,
            user=config.connection.user,
            database=config.scope.database,
            warehouse=config.connection.warehouse,
            role=config.connection.role,
            password=config.connection.password,
            private_key_path=config.connection.private_key_path,
            private_key_passphrase=config.connection.private_key_passphrase,
        )

    elif dialect in ("postgres", "postgresql"):
        connector = PostgresConnector(
            host=config.connection.host,
            port=config.connection.port,
            database=config.connection.database or config.scope.database,
            user=config.connection.user,
            password=config.connection.password,
            sslmode=config.connection.sslmode,
            dsn=config.connection.dsn,
        )

    else:
        raise ValueError(
            f"Unsupported dialect: '{dialect}'. "
            "Supported dialects: bigquery, duckdb, postgres, snowflake, sqlite"
        )

    # Plumb sampling method from config into connector
    connector.sample_method = config.checks.sample_method
    return connector
