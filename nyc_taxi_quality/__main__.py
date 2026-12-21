"""Command-line interface for ingestion, export and aggregate reporting."""

import argparse
import json
from pathlib import Path

import duckdb

from .pipeline import audit_month, export_month, month_report, process_month
from .source import official_source, official_zones, parse_month


JANUARY_2023 = {
    "source_month": "2023-01",
    "source_sha256": "32df6f67578fa86c484a6b5ef23a5281992ff085521082340b0f9e5889e9a572",
    "zone_sha256": "1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed",
    "rules_version": "1",
    "source_rows": 3_066_766,
    "valid_rows": 2_998_621,
    "rejected_rows": 68_145,
    "rows_by_reason_count": {1: 60_848, 2: 6_863, 3: 434},
    "multi_reason_rows": 7_297,
    "alerts": 75_876,
    "extra_alerts": 7_731,
    "rejected_pct": 2.22,
    "alerts_per_100_rows": 2.47,
    "difference_pp": 0.25,
    "relative_excess_pct": 11.34,
}


def reproduce(workspace: Path) -> dict:
    """Verify both TLC inputs and the January 2023 audit before publishing a snapshot."""
    reference = JANUARY_2023
    month = parse_month(reference["source_month"])
    source = official_source(
        workspace, reference["source_month"], expected_sha256=reference["source_sha256"]
    )
    zones = official_zones(workspace, expected_sha256=reference["zone_sha256"])
    database = workspace / "warehouse.duckdb"
    result = process_month(database, source, zones, month, expected=reference)
    snapshot = export_month(database, month, workspace / "silver")
    return {**result, "snapshot": str(snapshot), "verified": True}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, default=Path("data"))
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="Load one source month transactionally")
    run.add_argument("month", help="Source month (YYYY-MM)")
    run.add_argument("--input", type=Path, help="Local Parquet instead of official download")
    run.add_argument("--zones", type=Path, help="Local lookup instead of official download")
    run.add_argument("--replace", action="store_true")
    run.add_argument("--export", action="store_true")
    report = commands.add_parser("report", help="Print aggregate quality metrics")
    report.add_argument("month")
    audit = commands.add_parser("audit", help="Compare rejected rows with individual alerts")
    audit.add_argument("month", help="Stored month (YYYY-MM)")
    commands.add_parser("reproduce", help="Verify January 2023 TLC data and download missing inputs")
    export = commands.add_parser("export", help="Create an immutable Parquet snapshot")
    export.add_argument("month")
    args = parser.parse_args()

    database = args.workspace / "warehouse.duckdb"
    if args.command == "reproduce":
        result = reproduce(args.workspace)
    elif args.command == "run":
        month = parse_month(args.month)
        source = args.input if args.input else official_source(args.workspace, args.month)
        zones = args.zones if args.zones else official_zones(args.workspace)
        result = process_month(database, source, zones, month, args.replace)
        if args.export:
            result["snapshot"] = str(export_month(database, month, args.workspace / "silver"))
    elif args.command in ("report", "audit"):
        query = audit_month if args.command == "audit" else month_report
        with duckdb.connect(str(database), read_only=True) as connection:
            result = query(connection, parse_month(args.month))
    else:
        snapshot = export_month(database, parse_month(args.month), args.workspace / "silver")
        result = {"snapshot": str(snapshot)}

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
