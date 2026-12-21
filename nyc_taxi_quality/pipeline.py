"""Build a relational, transactionally consistent monthly data product."""

import json
import tempfile
import time
from datetime import date
from pathlib import Path

import duckdb

from .source import file_sha256, read_zones


RULES_VERSION = "1"
SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
REQUIRED_COLUMNS = {
    "vendor_id": ("vendorid", "DOUBLE"),
    "pickup_at": ("tpep_pickup_datetime", "TIMESTAMP"),
    "dropoff_at": ("tpep_dropoff_datetime", "TIMESTAMP"),
    "trip_distance": ("trip_distance", "DOUBLE"),
    "pickup_zone_id": ("pulocationid", "DOUBLE"),
    "dropoff_zone_id": ("dolocationid", "DOUBLE"),
    "payment_type": ("payment_type", "DOUBLE"),
    "fare_amount": ("fare_amount", "DECIMAL(18, 2)"),
    "total_amount": ("total_amount", "DECIMAL(18, 2)"),
}
OPTIONAL_COLUMNS = {
    "passenger_count": ("passenger_count", "DOUBLE", "invalid_passenger_encoding"),
    "airport_fee": ("airport_fee", "DECIMAL(18, 2)", "invalid_airport_fee"),
    "cbd_congestion_fee": ("cbd_congestion_fee", "DECIMAL(18, 2)", "invalid_cbd_fee"),
}


def normalized_projection(connection, source: Path) -> str:
    """Map incoming names to a typed analytical schema, including schema drift."""
    fields = connection.execute(
        "SELECT name, num_children FROM parquet_schema(?)", [str(source)]
    ).fetchall()
    if any(children for _, children in fields[1:]):
        raise ValueError("The TLC trip schema must contain flat columns.")
    columns = {}
    for original_name, _ in fields[1:]:
        normalized = original_name.strip().lower()
        if normalized in columns:
            raise ValueError(f"Ambiguous source column: {normalized}")
        columns[normalized] = '"' + original_name.replace('"', '""') + '"'

    expressions = ["file_row_number + 1 AS source_row"]
    for alias, (source_name, dtype) in REQUIRED_COLUMNS.items():
        if source_name not in columns:
            raise ValueError(f"Required source column is missing: {source_name}")
        expressions.append(f"TRY_CAST({columns[source_name]} AS {dtype}) AS {alias}")

    for alias, (source_name, dtype, invalid_flag) in OPTIONAL_COLUMNS.items():
        if source_name in columns:
            column = columns[source_name]
            expressions.append(f"TRY_CAST({column} AS {dtype}) AS {alias}")
            expressions.append(
                f"({column} IS NOT NULL AND TRY_CAST({column} AS {dtype}) IS NULL) AS {invalid_flag}"
            )
        else:
            expressions.extend([f"NULL::{dtype} AS {alias}", f"FALSE AS {invalid_flag}"])
    return ",\n".join(expressions)


def open_database(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(path))
    connection.execute("SET preserve_insertion_order = true")
    connection.execute((SQL_DIR / "schema.sql").read_text(encoding="utf-8"))
    return connection


def process_month(
    database: Path,
    source: Path,
    zone_lookup: Path,
    month: date,
    replace: bool = False,
    *,
    expected: dict | None = None,
) -> dict:
    if month.day != 1:
        raise ValueError("The source month must start on day one.")

    source_hash = file_sha256(source)
    zone_hash = file_sha256(zone_lookup)
    zones = read_zones(zone_lookup)
    with open_database(database) as connection:
        connection.execute("BEGIN TRANSACTION")
        try:
            old_month = connection.execute(
                "SELECT source_sha256, zone_sha256, rules_version FROM ingest_manifest "
                "WHERE source_month = ?", [month]
            ).fetchone()
            fingerprint = (source_hash, zone_hash, RULES_VERSION)
            if old_month == fingerprint:
                result = audit_month(connection, month, expected=expected)
                connection.execute("COMMIT")
                return {"status": "skipped", **result}
            if old_month is not None and not replace:
                raise ValueError("Month already exists with different inputs. Use --replace explicitly.")

            stored_zones = connection.execute(
                "SELECT DISTINCT zone_sha256 FROM ingest_manifest"
            ).fetchall()
            if stored_zones and stored_zones != [(zone_hash,)]:
                raise ValueError("Zone lookup changed. Create a new workspace to rebuild all months.")

            if not stored_zones:
                connection.executemany("INSERT INTO dim_zone VALUES (?, ?, ?, ?)", zones)

            projection = normalized_projection(connection, source)
            connection.execute(
                f"CREATE TEMP TABLE normalized AS SELECT {projection}\n"
                "FROM read_parquet(?, file_row_number = true)", [str(source)]
            )
            quality_sql = (SQL_DIR / "quality.sql").read_text(encoding="utf-8").strip().rstrip(";")
            connection.execute(
                "CREATE TEMP TABLE staged AS " + quality_sql, [month, month]
            )
            source_rows, valid_rows, rejected_rows, original_alerts = connection.execute(
                "SELECT count(*), count(*) FILTER (WHERE len(reasons) = 0), "
                "count(*) FILTER (WHERE len(reasons) > 0), sum(len(reasons)) FROM staged"
            ).fetchone()
            if not source_rows or source_rows != valid_rows + rejected_rows:
                raise ValueError("Empty source or incorrect row reconciliation.")
            if file_sha256(source) != source_hash or file_sha256(zone_lookup) != zone_hash:
                raise ValueError("An input file changed during processing.")

            connection.execute("DELETE FROM fact_trip WHERE source_month = ?", [month])
            connection.execute("DELETE FROM rejected_trip WHERE source_month = ?", [month])
            connection.execute("DELETE FROM ingest_manifest WHERE source_month = ?", [month])
            connection.execute(
                """
                INSERT INTO fact_trip
                SELECT ?, source_row, vendor_id::INTEGER, pickup_at, dropoff_at,
                       passenger_count::INTEGER, trip_distance,
                       pickup_zone_id::INTEGER, dropoff_zone_id::INTEGER,
                       payment_type::INTEGER, fare_amount, total_amount,
                       airport_fee, cbd_congestion_fee
                FROM staged WHERE len(reasons) = 0
                """, [month]
            )
            connection.execute(
                "INSERT INTO rejected_trip SELECT ?, source_row, reasons "
                "FROM staged WHERE len(reasons) > 0", [month]
            )
            connection.execute(
                "INSERT INTO ingest_manifest "
                "(source_month, source_sha256, zone_sha256, rules_version, "
                "source_rows, valid_rows, rejected_rows, original_alerts) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [month, source_hash, zone_hash, RULES_VERSION,
                 source_rows, valid_rows, rejected_rows, original_alerts],
            )
            result = audit_month(connection, month, expected=expected)
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise
        return {"status": "loaded", **result}


def audit_month(connection, month: date, *, expected: dict | None = None) -> dict:
    """Reconcile stored rows, individual rule alerts and optional reference values."""
    sql = (SQL_DIR / "analysis.sql").read_text(encoding="utf-8").strip().rstrip(";")
    cursor = connection.execute(f"SELECT * FROM ({sql}) WHERE source_month = ?", [month])
    record = cursor.fetchone()
    if record is None:
        raise ValueError("The requested month has not been processed.")
    result = dict(zip((field[0] for field in cursor.description), record))
    result["source_month"] = month.strftime("%Y-%m")
    if not result["reconciled"]:
        raise ValueError(f"Stored rows and alerts do not reconcile for {month:%Y-%m}.")
    for name, value in (expected or {}).items():
        if result[name] != value:
            raise ValueError(
                f"Reference mismatch for {month:%Y-%m} {name}: "
                f"expected {value}, got {result[name]}."
            )
    return result


def month_report(connection, month: date) -> dict:
    """Keep the original report.json contract for existing snapshots."""
    audit = audit_month(connection, month)
    fields = (
        "source_month", "source_sha256", "zone_sha256", "rules_version",
        "source_rows", "valid_rows", "rejected_rows", "rejection_reasons",
    )
    return {name: audit[name] for name in fields}


SNAPSHOT_TABLES = (
    ("fact_trip", "valid_trips.parquet", "valid_rows"),
    ("rejected_trip", "rejected_trips.parquet", "rejected_rows"),
)


def _verify_snapshot(connection, month: date, folder: Path, report: dict) -> None:
    """Compare complete rows, including nulls and reason lists, without changing the manifest."""
    for table, filename, count_key in SNAPSHOT_TABLES:
        mismatch = f"Snapshot {filename} does not match the database for {month:%Y-%m}."
        path = str(folder / filename)
        stored_schema = connection.execute(f"SELECT * FROM {table} LIMIT 0").description
        exported_schema = connection.execute("SELECT * FROM read_parquet(?) LIMIT 0", [path]).description
        if stored_schema != exported_schema:
            raise ValueError(mismatch)
        joined_rows, differences = connection.execute(
            f"""
            SELECT count(*), count(*) FILTER (WHERE stored IS DISTINCT FROM exported)
            FROM (SELECT * FROM {table} WHERE source_month = ?) AS stored
            FULL OUTER JOIN read_parquet(?) AS exported USING (source_month, source_row)
            """, [month, path]
        ).fetchone()
        if differences or joined_rows != report[count_key]:
            raise ValueError(mismatch)


def export_month(database: Path, month: date, destination: Path) -> Path:
    """Export a full immutable snapshot, using a temporary directory first."""
    with duckdb.connect(str(database), read_only=True) as connection:
        report = month_report(connection, month)
        fingerprint = (
            f"{report['source_sha256'][:16]}-{report['zone_sha256'][:16]}"
            f"-v{report['rules_version']}"
        )
        month_dir = destination.resolve() / report["source_month"]
        month_dir.mkdir(parents=True, exist_ok=True)
        snapshot = month_dir / fingerprint
        if snapshot.exists():
            if json.loads((snapshot / "report.json").read_text(encoding="utf-8")) != report:
                raise ValueError("Existing snapshot manifest differs from the database.")
            _verify_snapshot(connection, month, snapshot, report)
            return snapshot

    with tempfile.TemporaryDirectory(dir=month_dir, prefix="snapshot-") as stage_dir:
        stage = Path(stage_dir)
        with duckdb.connect(str(database), read_only=True) as connection:
            if month_report(connection, month) != report:
                raise ValueError("Month changed before export. Retry to create a new snapshot.")
            for table, filename, _ in SNAPSHOT_TABLES:
                target = str(stage / filename).replace("'", "''")
                connection.execute(
                    f"COPY (SELECT * FROM {table} WHERE source_month = ? ORDER BY source_row) "
                    f"TO '{target}' (FORMAT PARQUET, COMPRESSION ZSTD)", [month]
                )
            _verify_snapshot(connection, month, stage, report)
        (stage / "report.json").write_text(
            json.dumps(report, indent=2) + "\n", encoding="utf-8"
        )
        # Close the database before moving the completed snapshot. Transient
        # Windows file locks can otherwise interfere with publishing it.
        for attempt in range(5):
            try:
                stage.rename(snapshot)
                break
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.25 * 2 ** attempt)
    return snapshot
