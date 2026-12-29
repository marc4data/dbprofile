"""Table sample extract — SELECT the first N rows of every table in scope.

`dbprofile extract` answers "what does the data actually look like?" without
running any quality checks. It reuses the same `scope:` block as `run`, pulls
N rows from each table, and writes one Excel workbook per schema with one tab
per table.

Two layers, kept apart so each can be tested alone:
  * sample_tables()           — talks to the warehouse, returns plain data
  * write_extract_workbooks() — turns that data into .xlsx files
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime, time, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from openpyxl import Workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from rich.console import Console

from dbprofile.config import ProfileConfig
from dbprofile.connectors.base import BaseConnector
from dbprofile.orchestrator import discover_work
from dbprofile.output_dir import auto_name, extract_stem

console = Console()

# Excel hard limits.
_MAX_SHEET_NAME = 31
_MAX_CELL_CHARS = 32_767
_BAD_SHEET_CHARS = re.compile(r"[\[\]:*?/\\]")
# Excel stores numbers as 64-bit floats: integers past ~15 digits silently lose
# precision. Those are almost always IDs, so write them as text instead.
_MAX_SAFE_INT = 10**15

# Print-friendly header: light fill, dark text (see CLAUDE.md print rules).
_HEADER_FILL = PatternFill("solid", fgColor="D9E1F2")
_HEADER_FONT = Font(bold=True, color="1A1A1A")
_BORDER = Side(style="thin", color="8E99A6")


@dataclass
class TableSample:
    """The rows pulled from one table (or the reason that failed)."""
    schema: str
    table: str
    columns: list[str] = field(default_factory=list)
    rows: list[list[Any]] = field(default_factory=list)
    error: str | None = None


# ---------------------------------------------------------------------------
# Layer 1 — query the warehouse
# ---------------------------------------------------------------------------

def sample_tables(
    cfg: ProfileConfig,
    connector: BaseConnector,
    rows: int,
) -> list[TableSample]:
    """Run `SELECT * ... LIMIT <rows>` for every table the scope selects.

    A table that fails (permissions, dropped mid-run) is recorded with its
    error and the run continues — one bad table should not lose the rest.
    """
    schemas, work = discover_work(cfg, connector)
    if not work:
        console.print("[yellow]No tables found. Check your scope config.[/yellow]")
        return []

    console.print(
        f"[bold]Extracting up to {rows:,} rows from {len(work)} table(s) "
        f"across {len(schemas)} schema(s)[/bold]"
    )

    samples: list[TableSample] = []
    for schema, table in work:
        label = f"{schema}.{table}"
        table_ref = connector.qualified_table(table, schema, cfg.scope.project)
        try:
            result = connector.execute(f"SELECT * FROM {table_ref} LIMIT {int(rows)}")
            if result:
                columns = list(result[0].keys())
                data = [[row.get(c) for c in columns] for row in result]
            else:
                # Empty table: no rows to read names from, so ask the catalog,
                # so the tab still shows the table's shape.
                columns = [c["name"] for c in connector.get_columns(table, schema)]
                data = []
            samples.append(TableSample(schema, table, columns, data))
            console.print(f"  [green]{len(data):>9,} rows[/green]  {label}")
        except Exception as exc:  # noqa: BLE001 — report and keep going
            samples.append(TableSample(schema, table, error=str(exc)))
            console.print(f"  [red]{'FAILED':>9}[/red]  {label}: {exc}")
    return samples


# ---------------------------------------------------------------------------
# Layer 2 — write Excel
# ---------------------------------------------------------------------------

def _sheet_name(table: str, used: set[str]) -> str:
    """Excel-safe, unique (case-insensitively) tab name for a table.

    Excel caps tab names at 31 characters and forbids []:*?/\\ — so long names
    are cut and two tables that collide after cutting get a _2, _3 suffix.
    """
    base = _BAD_SHEET_CHARS.sub("_", table).strip("'")[:_MAX_SHEET_NAME] or "sheet"
    name, n = base, 1
    while name.lower() in used:
        n += 1
        suffix = f"_{n}"
        name = base[: _MAX_SHEET_NAME - len(suffix)] + suffix
    used.add(name.lower())
    return name


def _to_excel_value(v: Any) -> Any:
    """Convert a warehouse value into something openpyxl can store."""
    if v is None or isinstance(v, bool):
        return v
    if isinstance(v, int):
        return str(v) if abs(v) >= _MAX_SAFE_INT else v
    if isinstance(v, float):
        return v
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, datetime):
        # Excel has no timezone support: normalise to UTC, then drop the tz.
        if v.tzinfo is not None:
            v = v.astimezone(timezone.utc).replace(tzinfo=None)
        return v
    if isinstance(v, (date, time)):
        return v
    if isinstance(v, (bytes, bytearray, memoryview)):
        v = bytes(v).hex()
    elif isinstance(v, (dict, list, tuple)):
        v = json.dumps(v, default=str)
    else:
        v = str(v)
    v = ILLEGAL_CHARACTERS_RE.sub("", v)
    return v[:_MAX_CELL_CHARS]


def _write_sheet(wb: Workbook, name: str, sample: TableSample) -> None:
    ws = wb.create_sheet(name)

    for c, col_name in enumerate(sample.columns, start=1):
        cell = ws.cell(row=1, column=c, value=str(col_name))
        cell.font = _HEADER_FONT
        cell.fill = _HEADER_FILL
        cell.border = Border(bottom=_BORDER)
        cell.alignment = Alignment(vertical="center")

    for r, row in enumerate(sample.rows, start=2):
        for c, raw in enumerate(row, start=1):
            cell = ws.cell(row=r, column=c, value=_to_excel_value(raw))
            # A text value like "=SUM(A1)" would otherwise become a live
            # formula — force it to stay text.
            if isinstance(cell.value, str) and cell.value.startswith("="):
                cell.data_type = "s"

    # Widths sized from the header and first rows, within a readable range.
    for c, col_name in enumerate(sample.columns, start=1):
        longest = len(str(col_name))
        for row in sample.rows[:200]:
            longest = max(longest, len(str(row[c - 1])) if row[c - 1] is not None else 0)
        ws.column_dimensions[get_column_letter(c)].width = min(max(longest + 2, 8), 50)

    ws.freeze_panes = "A2"
    if sample.columns:
        last_col = get_column_letter(len(sample.columns))
        ws.auto_filter.ref = f"A1:{last_col}{len(sample.rows) + 1}"


def write_extract_workbooks(
    samples: list[TableSample],
    cfg: ProfileConfig,
    out_dir: Path,
    run_at: datetime,
) -> list[Path]:
    """Write one workbook per schema: tab per table, named `<table>`.

    Filename: sample_<dialect>_<database>_<schema>_<YYYYMMDD>.xlsx
    Re-running on the same day overwrites that file.
    Tables that failed to extract get no tab; they are reported by the caller.
    """
    by_schema: dict[str, list[TableSample]] = {}
    for s in samples:
        if s.error is None:
            by_schema.setdefault(s.schema, []).append(s)

    paths: list[Path] = []
    for schema, tables in by_schema.items():
        wb = Workbook()
        wb.remove(wb.active)           # drop the default empty "Sheet"
        used: set[str] = set()
        for sample in tables:
            _write_sheet(wb, _sheet_name(sample.table, used), sample)

        fname = auto_name(extract_stem(cfg, schema), "xlsx", prefix="sample_", run_at=run_at)
        path = out_dir / fname
        wb.save(path)
        paths.append(path)
    return paths
