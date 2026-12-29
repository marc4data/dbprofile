"""Tests for `dbprofile extract` — SELECT TOP X from every table, one workbook per schema.

Runs against a real DuckDB file with two schemas, so discovery, the SELECT,
and the Excel output are all exercised together.
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import pytest
from click.testing import CliRunner
from openpyxl import load_workbook

from dbprofile.cli import main
from dbprofile.config import ExtractConfig
from dbprofile.extract import _sheet_name, _to_excel_value

# ── Fixtures ────────────────────────────────────────────────────────────────


@pytest.fixture
def two_schema_db(tmp_path) -> Path:
    import duckdb
    db_path = tmp_path / "bootcamp.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE SCHEMA marts")
    conn.execute("CREATE SCHEMA raw")
    conn.execute("CREATE TABLE marts.fct_games AS SELECT i AS game_id, 'g' || i AS name "
                 "FROM range(1, 51) t(i)")
    conn.execute("CREATE TABLE marts.dim_teams AS SELECT i AS team_id FROM range(1, 8) t(i)")
    conn.execute("CREATE TABLE raw.events AS SELECT i AS event_id FROM range(1, 31) t(i)")
    conn.execute("CREATE TABLE raw.empty_table (a INTEGER, b VARCHAR)")
    conn.close()
    return db_path


def _write_cfg(tmp_path: Path, db: Path, extra: str = "") -> Path:
    cfg = tmp_path / "cfg.yaml"
    cfg.write_text(
        f"""
connection:
  dialect: duckdb
  database_path: {db}

scope:
  schemas: [marts, raw]
{extra}
""",
        encoding="utf-8",
    )
    return cfg


def _run(args):
    return CliRunner().invoke(main, args, catch_exceptions=False)


# ── CLI end to end ──────────────────────────────────────────────────────────


class TestExtractCommand:
    def test_one_workbook_per_schema_with_tab_per_table(self, tmp_path, two_schema_db):
        cfg = _write_cfg(tmp_path, two_schema_db, "extract:\n  rows: 10")
        proj = tmp_path / "proj"
        result = _run(["extract", "--config", str(cfg), "--project-dir", str(proj)])
        assert result.exit_code == 0, result.output

        files = sorted(p.name for p in (proj / "dq_eda").glob("*.xlsx"))
        stamp = dt.datetime.utcnow().strftime("%Y%m%d")
        assert files == [
            f"sample_duckdb_bootcamp_marts_{stamp}.xlsx",
            f"sample_duckdb_bootcamp_raw_{stamp}.xlsx",
        ]

        marts = load_workbook(proj / "dq_eda" / files[0])
        assert sorted(marts.sheetnames) == ["dim_teams", "fct_games"]
        assert len(load_workbook(proj / "dq_eda" / files[1]).sheetnames) == 2

    def test_yaml_rows_limit_applies_per_table(self, tmp_path, two_schema_db):
        cfg = _write_cfg(tmp_path, two_schema_db, "extract:\n  rows: 10")
        proj = tmp_path / "proj"
        _run(["extract", "--config", str(cfg), "--project-dir", str(proj)])
        wb = load_workbook(next((proj / "dq_eda").glob("*marts*.xlsx")))
        # 10 rows + header; dim_teams only has 7 rows so it returns all of them
        assert wb["fct_games"].max_row == 11
        assert wb["dim_teams"].max_row == 8

    def test_cli_rows_flag_overrides_yaml(self, tmp_path, two_schema_db):
        cfg = _write_cfg(tmp_path, two_schema_db, "extract:\n  rows: 10")
        proj = tmp_path / "proj"
        _run(["extract", "-c", str(cfg), "-p", str(proj), "--rows", "3"])
        wb = load_workbook(next((proj / "dq_eda").glob("*marts*.xlsx")))
        assert wb["fct_games"].max_row == 4

    def test_default_is_100_rows_when_yaml_omits_extract(self, tmp_path, two_schema_db):
        assert ExtractConfig().rows == 100

    def test_header_row_has_column_names(self, tmp_path, two_schema_db):
        cfg = _write_cfg(tmp_path, two_schema_db)
        proj = tmp_path / "proj"
        _run(["extract", "-c", str(cfg), "-p", str(proj)])
        ws = load_workbook(next((proj / "dq_eda").glob("*marts*.xlsx")))["fct_games"]
        assert [c.value for c in ws[1]] == ["game_id", "name"]

    def test_empty_table_still_gets_a_tab_with_headers(self, tmp_path, two_schema_db):
        cfg = _write_cfg(tmp_path, two_schema_db)
        proj = tmp_path / "proj"
        _run(["extract", "-c", str(cfg), "-p", str(proj)])
        ws = load_workbook(next((proj / "dq_eda").glob("*raw*.xlsx")))["empty_table"]
        assert [c.value for c in ws[1]] == ["a", "b"]
        assert ws.max_row == 1

    def test_exclude_tables_is_respected(self, tmp_path, two_schema_db):
        cfg = _write_cfg(tmp_path, two_schema_db, "  exclude_tables: [events]")
        proj = tmp_path / "proj"
        _run(["extract", "-c", str(cfg), "-p", str(proj)])
        wb = load_workbook(next((proj / "dq_eda").glob("*raw*.xlsx")))
        assert wb.sheetnames == ["empty_table"]

    def test_without_project_dir_falls_back_to_reports(self, tmp_path, two_schema_db, monkeypatch):
        monkeypatch.chdir(tmp_path)
        cfg = _write_cfg(tmp_path, two_schema_db)
        result = _run(["extract", "-c", str(cfg)])
        assert result.exit_code == 0, result.output
        assert len(list((tmp_path / "reports").glob("sample_*.xlsx"))) == 2

    def test_rows_above_excel_limit_is_rejected(self, tmp_path, two_schema_db):
        cfg = _write_cfg(tmp_path, two_schema_db)
        result = CliRunner().invoke(main, ["extract", "-c", str(cfg), "--rows", "2000000"])
        assert result.exit_code != 0
        assert "Excel" in result.output

    def test_failed_table_is_reported_and_exit_code_is_1(self, tmp_path, two_schema_db):
        cfg = _write_cfg(tmp_path, two_schema_db, "  tables: [fct_games, no_such_table]")
        proj = tmp_path / "proj"
        result = _run(["extract", "-c", str(cfg), "-p", str(proj)])
        assert result.exit_code == 1
        assert "no_such_table" in result.output
        # The good table was still written
        wb = load_workbook(next((proj / "dq_eda").glob("*marts*.xlsx")))
        assert wb.sheetnames == ["fct_games"]


class TestConfigValidation:
    @pytest.mark.parametrize("bad", [0, -5, 1_048_576])
    def test_rows_out_of_range_rejected(self, bad):
        with pytest.raises(ValueError):
            ExtractConfig(rows=bad)


# ── Unit tests for the Excel-safety helpers ─────────────────────────────────


class TestSheetName:
    def test_truncates_to_31_chars(self):
        assert len(_sheet_name("x" * 50, set())) == 31

    def test_replaces_forbidden_characters(self):
        assert _sheet_name("a/b:c*d?e[f]g\\h", set()) == "a_b_c_d_e_f_g_h"

    def test_collisions_after_truncation_get_suffix(self):
        used: set[str] = set()
        a = _sheet_name("x" * 40, used)
        b = _sheet_name("x" * 45, used)
        assert a != b and len(b) <= 31 and b.endswith("_2")

    def test_names_are_unique_case_insensitively(self):
        used: set[str] = set()
        assert _sheet_name("Orders", used) != _sheet_name("ORDERS", used)


class TestToExcelValue:
    def test_none_and_bool_pass_through(self):
        assert _to_excel_value(None) is None
        assert _to_excel_value(True) is True

    def test_decimal_becomes_float(self):
        assert _to_excel_value(Decimal("1.25")) == 1.25

    def test_huge_integer_becomes_text_to_avoid_precision_loss(self):
        assert _to_excel_value(12345678901234567890) == "12345678901234567890"
        assert _to_excel_value(42) == 42

    def test_tz_aware_datetime_is_converted_to_naive_utc(self):
        est = dt.timezone(dt.timedelta(hours=-5))
        v = _to_excel_value(dt.datetime(2026, 1, 1, 12, 0, tzinfo=est))
        assert v == dt.datetime(2026, 1, 1, 17, 0) and v.tzinfo is None

    def test_containers_and_bytes_become_text(self):
        assert _to_excel_value({"a": 1}) == '{"a": 1}'
        assert _to_excel_value(b"\x01\xff") == "01ff"

    def test_illegal_control_characters_are_stripped(self):
        assert _to_excel_value("ab\x00\x07cd") == "abcd"

    def test_long_text_is_cut_to_excel_cell_limit(self):
        assert len(_to_excel_value("x" * 40_000)) == 32_767


class TestFormulaInjection:
    def test_text_starting_with_equals_stays_text(self, tmp_path):
        from dbprofile.config import ProfileConfig
        from dbprofile.extract import TableSample, write_extract_workbooks

        cfg = ProfileConfig.model_validate({
            "connection": {"dialect": "duckdb", "database_path": "x.duckdb"},
            "scope": {"schemas": ["s"]},
        })
        sample = TableSample("s", "t", ["v"], [["=1+1"]])
        (path,) = write_extract_workbooks([sample], cfg, tmp_path, dt.datetime(2026, 1, 1))
        cell = load_workbook(path)["t"]["A2"]
        assert cell.data_type == "s" and cell.value == "=1+1"
