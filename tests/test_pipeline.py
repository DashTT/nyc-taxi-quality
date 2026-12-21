import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

import duckdb

from nyc_taxi_quality import __main__ as cli
from nyc_taxi_quality.pipeline import audit_month, export_month, month_report, process_month
from nyc_taxi_quality.source import TLC_TRIPS, TLC_ZONES, file_sha256, parse_month, read_zones


def create_test_inputs(workspace: Path) -> tuple[Path, Path]:
    raw = workspace / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    trips = raw / "yellow_tripdata_2024-01.parquet"
    zones = raw / "taxi_zone_lookup.csv"
    zones.write_text(
        "LocationID,Borough,Zone,service_zone\n"
        "1,Test Borough,North,Test\n"
        "2,Test Borough,South,Test\n",
        encoding="utf-8",
    )
    if not trips.exists():
        target = str(trips).replace("'", "''")
        with duckdb.connect() as connection:
            connection.execute(
                f"""
                COPY (
                    SELECT 1 AS VendorID,
                           TIMESTAMP '2024-01-05 12:00:00' + i * INTERVAL 1 HOUR
                               AS tpep_pickup_datetime,
                           TIMESTAMP '2024-01-05 12:15:00' + i * INTERVAL 1 HOUR
                               AS tpep_dropoff_datetime,
                           CASE WHEN i = 4 THEN -1.0 ELSE 3.2 END AS trip_distance,
                           CASE WHEN i = 5 THEN 1.25 ELSE 1.0 END AS PULocationID,
                           2 AS DOLocationID,
                           1 AS payment_type,
                           CASE WHEN i = 6 THEN -8.0 ELSE 8.0 END AS fare_amount,
                           10.0 AS total_amount,
                           0 AS passenger_count,
                           0.0 AS Airport_fee
                    FROM range(7) AS ids(i)
                ) TO '{target}' (FORMAT PARQUET)
                """
            )
    return trips, zones


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.workspace = Path(self.temporary.name)
        self.source, self.zones = create_test_inputs(self.workspace)
        self.database = self.workspace / "warehouse.duckdb"
        self.month = parse_month("2024-01")

    def tearDown(self):
        self.temporary.cleanup()

    def test_quality_reconciliation_and_schema_alias(self):
        result = process_month(self.database, self.source, self.zones, self.month)
        self.assertEqual(result["source_rows"], 7)
        self.assertEqual(result["valid_rows"], 4)
        self.assertEqual(result["rejected_rows"], 3)
        self.assertEqual(result["rejection_reasons"], {
            "invalid_pickup_zone": 1,
            "invalid_required_amount": 1,
            "invalid_trip_distance": 1,
        })
        with duckdb.connect(str(self.database), read_only=True) as connection:
            row = connection.execute(
                "SELECT count(*), sum(passenger_count), count(cbd_congestion_fee), "
                "sum(airport_fee) FROM fact_trip"
            ).fetchone()
            self.assertEqual(row, (4, 0, 0, 0))
            self.assertEqual(
                connection.execute("SELECT sum(trips) FROM monthly_zone_summary").fetchone()[0], 4
            )
            self.assertEqual(connection.execute(
                "SELECT source_row, reasons FROM rejected_trip ORDER BY source_row"
            ).fetchall(), [
                (5, ["invalid_trip_distance"]),
                (6, ["invalid_pickup_zone"]),
                (7, ["invalid_required_amount"]),
            ])

    def test_zone_average_rounds_the_same_in_both_input_orders(self):
        # Both zones average exactly 11.5455 miles. Only the order differs.
        source = self.workspace / "distances.parquet"
        with duckdb.connect() as connection:
            connection.execute(
                f"""
                COPY (
                    WITH trip AS (
                        SELECT * FROM read_parquet(?) ORDER BY tpep_pickup_datetime LIMIT 1
                    )
                    SELECT trip.* REPLACE (
                        zone AS PULocationID,
                        IF(i < 9, 11.54, 11.55) AS trip_distance
                    )
                    FROM trip CROSS JOIN range(1, 3) z(zone) CROSS JOIN range(20) seq(i)
                    ORDER BY zone, IF(zone = 1, i, -i)
                ) TO '{source}' (FORMAT PARQUET)
                """, [str(self.source)]
            )
        process_month(self.database, source, self.zones, self.month)
        with duckdb.connect(str(self.database), read_only=True) as connection:
            rows = connection.execute(
                "SELECT pickup_zone_id, trips, avg_trip_miles FROM monthly_zone_summary "
                "ORDER BY pickup_zone_id"
            ).fetchall()
        self.assertEqual(rows, [(1, 20, 11.546), (2, 20, 11.546)])

    def test_three_reasons_count_as_one_rejection(self):
        source = self.workspace / "overlap.parquet"
        with duckdb.connect() as connection:
            connection.execute(
                f"""
                COPY (
                    SELECT * REPLACE (
                        IF(trip_distance < 0, 1.25, 1) AS PULocationID,
                        IF(trip_distance < 0, -1, 8) AS fare_amount
                    )
                    FROM read_parquet(?) ORDER BY tpep_pickup_datetime
                ) TO '{source}' (FORMAT PARQUET)
                """, [str(self.source)]
            )
        process_month(self.database, source, self.zones, self.month)
        with duckdb.connect(str(self.database), read_only=True) as connection:
            audit = audit_month(connection, self.month)
            self.assertEqual(connection.execute(
                "SELECT source_row, reasons FROM rejected_trip"
            ).fetchall(), [
                (5, ["invalid_trip_distance", "invalid_pickup_zone", "invalid_required_amount"])
            ])
        self.assertEqual(audit["rows_by_reason_count"], {3: 1})
        self.assertEqual(audit["rejected_rows"], 1)
        self.assertEqual(audit["multi_reason_rows"], 1)
        self.assertEqual(audit["alerts"], 3)
        self.assertEqual(audit["extra_alerts"], 2)
        self.assertEqual(audit["rejected_pct"], 14.29)
        self.assertEqual(audit["alerts_per_100_rows"], 42.86)
        self.assertEqual(audit["difference_pp"], 28.57)
        self.assertEqual(audit["relative_excess_pct"], 200.0)

        # Removing one reason keeps the row rejected and both row counts unchanged.
        with duckdb.connect(str(self.database)) as connection:
            connection.execute("UPDATE rejected_trip SET reasons = reasons[1:2]")
            with self.assertRaisesRegex(ValueError, "do not reconcile"):
                audit_month(connection, self.month)
        with self.assertRaisesRegex(ValueError, "do not reconcile"):
            process_month(self.database, source, self.zones, self.month)

    def test_legacy_manifest_remains_readable_without_an_alert_total(self):
        process_month(self.database, self.source, self.zones, self.month)
        snapshot = export_month(self.database, self.month, self.workspace / "silver")
        with duckdb.connect(str(self.database)) as connection:
            connection.execute("ALTER TABLE ingest_manifest DROP COLUMN original_alerts")
        with duckdb.connect(str(self.database), read_only=True) as connection:
            self.assertEqual(audit_month(connection, self.month)["alerts"], 3)
        self.assertEqual(snapshot, export_month(self.database, self.month, self.workspace / "silver"))
        retry = process_month(self.database, self.source, self.zones, self.month)
        self.assertEqual(retry["status"], "skipped")
        with duckdb.connect(str(self.database), read_only=True) as connection:
            self.assertIsNone(connection.execute("SELECT original_alerts FROM ingest_manifest").fetchone()[0])

    def test_empty_snapshot_still_requires_the_exact_schema(self):
        valid = self.workspace / "valid.parquet"
        with duckdb.connect() as connection:
            connection.execute(
                f"COPY (SELECT * FROM read_parquet(?) LIMIT 3) TO '{valid}' (FORMAT PARQUET)",
                [str(self.source)],
            )
        process_month(self.database, valid, self.zones, self.month)
        snapshot = export_month(self.database, self.month, self.workspace / "silver")
        for columns in ("source_month, source_row", "source_month, source_row, 'wrong' AS reasons"):
            with self.subTest(columns=columns):
                altered = self.workspace / "empty.parquet"
                with duckdb.connect(str(self.database), read_only=True) as connection:
                    connection.execute(
                        f"COPY (SELECT {columns} FROM rejected_trip) TO '{altered}' (FORMAT PARQUET)"
                    )
                altered.replace(snapshot / "rejected_trips.parquet")
                with self.assertRaisesRegex(ValueError, "Snapshot rejected_trips.parquet does not match"):
                    export_month(self.database, self.month, self.workspace / "silver")

    def test_idempotent_retry_and_snapshot(self):
        first = process_month(self.database, self.source, self.zones, self.month)
        second = process_month(self.database, self.source, self.zones, self.month)
        self.assertEqual(second["status"], "skipped")
        self.assertEqual(first["valid_rows"], second["valid_rows"])
        snapshot = export_month(self.database, self.month, self.workspace / "silver")
        self.assertEqual(snapshot, export_month(self.database, self.month, self.workspace / "silver"))
        self.assertTrue((snapshot / "valid_trips.parquet").exists())
        manifest = json.loads((snapshot / "report.json").read_text())
        self.assertEqual(set(manifest), {
            "source_month", "source_sha256", "zone_sha256", "rules_version",
            "source_rows", "valid_rows", "rejected_rows", "rejection_reasons",
        })
        with duckdb.connect() as connection:
            for kind in ("valid", "rejected"):
                count = connection.execute(
                    "SELECT count(*) FROM read_parquet(?)",
                    [str(snapshot / f"{kind}_trips.parquet")],
                ).fetchone()[0]
                self.assertEqual(count, manifest[f"{kind}_rows"])

    def test_retry_checks_stored_rows_and_reasons_before_skipping(self):
        for statement in (
            "DELETE FROM fact_trip WHERE source_row = 1",
            "DELETE FROM rejected_trip WHERE source_row = 5",
            "UPDATE rejected_trip SET reasons = [] WHERE source_row = 5",
            "UPDATE rejected_trip SET source_row = 1 WHERE source_row = 5",
            "UPDATE rejected_trip SET source_row = 8 WHERE source_row = 5",
            "UPDATE fact_trip SET source_row = 0 WHERE source_row = 1",
        ):
            with self.subTest(statement=statement), tempfile.TemporaryDirectory() as directory:
                database = Path(directory) / "damaged.duckdb"
                process_month(database, self.source, self.zones, self.month)
                with duckdb.connect(str(database)) as connection:
                    connection.execute(statement)
                    with self.assertRaisesRegex(ValueError, "do not reconcile"):
                        audit_month(connection, self.month)
                with self.assertRaisesRegex(ValueError, "do not reconcile"):
                    process_month(database, self.source, self.zones, self.month)
                with self.assertRaisesRegex(ValueError, "do not reconcile"):
                    export_month(database, self.month, self.workspace / "silver")

    def test_bad_replacement_rolls_back(self):
        process_month(self.database, self.source, self.zones, self.month)
        bad_file = self.workspace / "bad.parquet"
        with duckdb.connect() as connection:
            connection.execute(f"COPY (SELECT 1 AS wrong_column) TO '{bad_file}' (FORMAT PARQUET)")
        with self.assertRaisesRegex(ValueError, "already exists"):
            process_month(self.database, bad_file, self.zones, self.month)
        with self.assertRaisesRegex(ValueError, "Required source column"):
            process_month(self.database, bad_file, self.zones, self.month, replace=True)
        with duckdb.connect(str(self.database), read_only=True) as connection:
            self.assertEqual(month_report(connection, self.month)["source_rows"], 7)
            self.assertEqual(connection.execute("SELECT count(*) FROM fact_trip").fetchone()[0], 4)

    def test_insertion_failure_after_deletion_restores_entire_month(self):
        process_month(self.database, self.source, self.zones, self.month)
        replacement = self.workspace / "duplicate_pickups.parquet"
        tables = ("ingest_manifest", "fact_trip", "rejected_trip")
        with duckdb.connect(str(self.database)) as connection:
            before = [connection.execute(f"FROM {table} ORDER BY ALL").fetchall() for table in tables]
            # A test-only constraint fails inside INSERT, after all three DELETEs.
            connection.execute("CREATE UNIQUE INDEX unique_pickups ON fact_trip (pickup_at)")
            connection.execute(
                f"COPY (SELECT * FROM read_parquet(?) CROSS JOIN range(2)) "
                f"TO '{replacement}' (FORMAT PARQUET)", [str(self.source)]
            )
        with self.assertRaises(duckdb.ConstraintException):
            process_month(self.database, replacement, self.zones, self.month, replace=True)
        with duckdb.connect(str(self.database), read_only=True) as connection:
            after = [connection.execute(f"FROM {table} ORDER BY ALL").fetchall() for table in tables]
            self.assertEqual(after, before)

    def test_successful_incremental_month_and_explicit_replacement(self):
        process_month(self.database, self.source, self.zones, self.month)
        february = self.workspace / "february.parquet"
        replacement = self.workspace / "replacement.parquet"
        with duckdb.connect() as connection:
            connection.execute(
                f"COPY (SELECT * REPLACE (tpep_pickup_datetime + INTERVAL 1 MONTH "
                f"AS tpep_pickup_datetime, tpep_dropoff_datetime + INTERVAL 1 MONTH "
                f"AS tpep_dropoff_datetime) FROM read_parquet('{self.source}')) "
                f"TO '{february}' (FORMAT PARQUET)"
            )
            connection.execute(
                f"COPY (SELECT * FROM read_parquet('{self.source}') LIMIT 3) "
                f"TO '{replacement}' (FORMAT PARQUET)"
            )
        feb = process_month(self.database, february, self.zones, parse_month("2024-02"))
        self.assertEqual(feb["valid_rows"], 4)
        result = process_month(self.database, replacement, self.zones, self.month, replace=True)
        self.assertEqual(result["valid_rows"], 3)
        self.assertEqual(result["rejected_rows"], 0)
        with duckdb.connect(str(self.database), read_only=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM fact_trip").fetchone()[0], 7)
            self.assertEqual(connection.execute("SELECT count(*) FROM ingest_manifest").fetchone()[0], 2)
            january = audit_month(connection, self.month)
            self.assertEqual(january["source_rows"], 3)
            self.assertEqual(january["rows_by_reason_count"], {})
            self.assertEqual(january["rejection_reasons"], {})
            self.assertEqual(january["rejected_pct"], 0)
            self.assertEqual(january["alerts_per_100_rows"], 0)
            self.assertEqual(january["difference_pp"], 0)
            self.assertIsNone(january["relative_excess_pct"])
            february = audit_month(connection, parse_month("2024-02"))
            self.assertEqual(february["rows_by_reason_count"], {1: 3})
            self.assertEqual(february["rejected_pct"], 42.86)
            with self.assertRaisesRegex(ValueError, "has not been processed"):
                audit_month(connection, parse_month("2024-03"))

    def test_changed_zone_lookup_requires_full_rebuild(self):
        process_month(self.database, self.source, self.zones, self.month)
        revised = self.workspace / "zones.csv"
        revised.write_text(
            "LocationID,Borough,Zone,service_zone\n1,B,Changed,S\n2,B,Other,S\n"
        )
        with self.assertRaisesRegex(ValueError, "Zone lookup changed"):
            process_month(self.database, self.source, revised, parse_month("2024-02"))

    def test_invalid_zone_lookup(self):
        duplicated = self.workspace / "duplicate.csv"
        duplicated.write_text(
            "LocationID,Borough,Zone,service_zone\n1,B,A,S\n1,B,A,S\n"
        )
        with self.assertRaisesRegex(ValueError, "duplicate IDs"):
            read_zones(duplicated)

    def test_rejects_invalid_month(self):
        for value in ("2024-1", "2024-13", "2024-00"):
            with self.assertRaises(ValueError):
                parse_month(value)


def response(body, length=None):
    stream = io.BytesIO(body)
    stream.headers = {"Content-Length": str(len(body) if length is None else length)}
    return stream


class ReproductionTests(unittest.TestCase):
    """Exercise the full CLI with a small January fixture and no network access."""

    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.workspace = root / "review"
        self.database = self.workspace / "warehouse.duckdb"
        self.raw = self.workspace / "raw"
        source, zones = create_test_inputs(root)
        january = root / "yellow_tripdata_2023-01.parquet"
        with duckdb.connect() as connection:
            connection.execute(
                f"COPY (SELECT * REPLACE (tpep_pickup_datetime - INTERVAL 1 YEAR "
                f"AS tpep_pickup_datetime, tpep_dropoff_datetime - INTERVAL 1 YEAR "
                f"AS tpep_dropoff_datetime) FROM read_parquet(?)) "
                f"TO '{january}' (FORMAT PARQUET)", [str(source)]
            )
        self.trips, self.zones = january.read_bytes(), zones.read_bytes()
        self.cached_trips, self.cached_zones = self.raw / january.name, self.raw / zones.name
        self.reference = {
            "source_month": "2023-01", "rules_version": "1",
            "source_sha256": file_sha256(january), "zone_sha256": file_sha256(zones),
            "source_rows": 7, "valid_rows": 4, "rejected_rows": 3,
            "rows_by_reason_count": {1: 3}, "multi_reason_rows": 0,
            "alerts": 3, "extra_alerts": 0, "rejected_pct": 42.86,
            "alerts_per_100_rows": 42.86, "difference_pp": 0, "relative_excess_pct": 0,
        }
        self.enterContext(patch.object(cli, "JANUARY_2023", self.reference))
        self.urlopen = self.enterContext(patch("nyc_taxi_quality.source.urlopen"))

    def command(self, *args):
        argv = ["nyc_taxi_quality", "--workspace", str(self.workspace), *args]
        with patch("sys.argv", argv), redirect_stdout(io.StringIO()) as output:
            cli.main()
        return json.loads(output.getvalue())

    def test_reproduce_downloads_both_inputs_then_verifies_offline(self):
        self.urlopen.side_effect = [response(self.trips), response(self.zones)]
        first = self.command("reproduce")
        self.assertEqual(first["status"], "loaded")
        self.assertTrue(first["verified"])
        self.assertEqual([call.args[0].full_url for call in self.urlopen.call_args_list],
                         [TLC_TRIPS.format(month="2023-01"), TLC_ZONES])
        self.assertEqual(self.cached_trips.read_bytes(), self.trips)
        self.assertEqual(self.cached_zones.read_bytes(), self.zones)
        self.urlopen.side_effect = AssertionError("Unexpected network request")
        self.assertEqual(self.command("reproduce"), {**first, "status": "skipped"})
        self.reference["extra_alerts"] = 99
        with self.assertRaisesRegex(ValueError, "Reference mismatch.*extra_alerts"):
            self.command("reproduce")
        self.cached_trips.unlink()
        self.cached_zones.unlink()
        audit = self.command("audit", "2023-01")
        self.assertTrue(audit["reconciled"])
        self.assertEqual(audit["rows_by_reason_count"], {"1": 3})

    def test_changed_cached_files_are_preserved_and_block_ingestion(self):
        self.raw.mkdir(parents=True)
        self.urlopen.side_effect = AssertionError("Unexpected network request")
        for path in (self.cached_trips, self.cached_zones):
            with self.subTest(path=path):
                self.cached_trips.write_bytes(self.trips)
                self.cached_zones.write_bytes(self.zones)
                path.write_bytes(b"changed")
                with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                    self.command("reproduce")
                self.assertEqual(path.read_bytes(), b"changed")
                self.assertFalse(self.database.exists())

    def test_wrong_download_hash_never_enters_cache(self):
        self.urlopen.side_effect = [response(self.trips), response(self.zones + b"\n")]
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch.*taxi_zone_lookup"):
            self.command("reproduce")
        self.assertEqual(self.urlopen.call_count, 2)
        self.assertEqual(list(self.raw.iterdir()), [self.cached_trips])
        self.assertFalse(self.database.exists())

    @patch("nyc_taxi_quality.source.time.sleep")
    def test_generic_download_retries_validation_and_publication(self, sleep):
        invalid = response(b"<html>try again</html>")
        invalid.headers.clear()
        self.urlopen.side_effect = [invalid, response(self.trips), response(self.trips)]
        self.raw.mkdir(parents=True)
        self.cached_zones.write_bytes(self.zones)
        replace = Path.replace

        def locked_once(path, destination):
            if self.urlopen.call_count == 2:
                raise PermissionError("Temporarily locked")
            return replace(path, destination)

        with patch.object(Path, "replace", locked_once):
            self.assertEqual(self.command("run", "2023-01")["status"], "loaded")
        self.assertEqual(self.urlopen.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(self.cached_trips.read_bytes(), self.trips)
        self.assertEqual(self.cached_zones.read_bytes(), self.zones)
        self.assertFalse(list(self.raw.glob("*.part")))

    def test_changed_snapshot_values_block_verification_even_with_equal_counts(self):
        self.urlopen.side_effect = [response(self.trips), response(self.zones)]
        snapshot = Path(self.command("reproduce")["snapshot"])
        self.urlopen.side_effect = AssertionError("Unexpected network request")
        for filename, change in (
            ("valid_trips.parquet", "total_amount + 1 AS total_amount"),
            ("rejected_trips.parquet", "['incorrect_reason'] AS reasons"),
        ):
            with self.subTest(filename=filename):
                original = snapshot / filename
                saved = original.read_bytes()
                changed = self.workspace / "changed.parquet"
                with duckdb.connect() as connection:
                    connection.execute(
                        f"COPY (SELECT * REPLACE ({change}) FROM read_parquet(?)) "
                        f"TO '{changed}' (FORMAT PARQUET)", [str(original)]
                    )
                changed.replace(original)
                with self.assertRaisesRegex(ValueError, f"Snapshot {filename} does not match"):
                    self.command("reproduce")
                original.write_bytes(saved)

    @patch("nyc_taxi_quality.source.time.sleep")
    def test_partial_download_is_cleaned_and_retry_uses_valid_cache(self, sleep):
        self.urlopen.side_effect = [
            response(self.trips), OSError("Interrupted"), OSError("Interrupted"),
            response(self.zones[:10], length=len(self.zones)),
        ]
        with self.assertRaisesRegex(RuntimeError, "Incomplete download"):
            self.command("reproduce")
        self.assertEqual(list(self.raw.iterdir()), [self.cached_trips])
        self.assertFalse(self.database.exists())
        self.urlopen.side_effect = [response(self.zones)]
        self.assertTrue(self.command("reproduce")["verified"])
        self.assertEqual(self.urlopen.call_args.args[0].full_url, TLC_ZONES)

    def test_reference_mismatch_rolls_back_before_export(self):
        self.urlopen.side_effect = [response(self.trips), response(self.zones)]
        self.reference["rows_by_reason_count"] = {3: 1}
        with self.assertRaisesRegex(ValueError, "Reference mismatch.*rows_by_reason_count"):
            self.command("reproduce")
        self.assertFalse((self.workspace / "silver").exists())
        with duckdb.connect(str(self.database), read_only=True) as connection:
            for table in ("ingest_manifest", "fact_trip", "rejected_trip", "dim_zone"):
                self.assertEqual(connection.execute(f"FROM {table}").fetchall(), [])


if __name__ == "__main__":
    unittest.main()
