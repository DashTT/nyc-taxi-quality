"""Acquire and validate raw files without exposing partially downloaded data."""

import csv
import hashlib
import re
import tempfile
import time
from datetime import date
from http.client import HTTPException
from pathlib import Path
from urllib.request import Request, urlopen

import duckdb


TLC_TRIPS = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
TLC_ZONES = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


class _ChecksumMismatch(ValueError):
    """A pinned file changed. Retrying cannot establish a new reference."""


def parse_month(value: str) -> date:
    if not re.fullmatch(r"\d{4}-\d{2}", value):
        raise ValueError("Month must be in YYYY-MM format.")
    return date.fromisoformat(value + "-01")


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def validate_parquet(path: Path) -> None:
    with duckdb.connect() as connection:
        connection.execute("SELECT count(*) FROM read_parquet(?)", [str(path)]).fetchone()


def read_zones(path: Path) -> list[tuple[int, str, str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"LocationID", "Borough", "Zone", "service_zone"}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError("Zone lookup is missing required columns.")
        records = []
        seen = set()
        for row in reader:
            location_id = int(row["LocationID"])
            if location_id <= 0 or location_id in seen:
                raise ValueError("Zone lookup contains invalid or duplicate IDs.")
            if not row["Borough"].strip() or not row["Zone"].strip():
                raise ValueError("Zone lookup contains an empty borough or zone name.")
            seen.add(location_id)
            records.append((
                location_id, row["Borough"].strip(), row["Zone"].strip(),
                row["service_zone"].strip(),
            ))

    if not records:
        raise ValueError("Zone lookup is empty.")
    return sorted(records)


def download(url: str, destination: Path, validate, *, expected_sha256: str | None = None) -> Path:
    """Validate a complete download before publishing it to the raw cache."""
    def check(path: Path) -> None:
        if expected_sha256 is not None:
            actual = file_sha256(path)
            if actual != expected_sha256:
                raise _ChecksumMismatch(
                    f"SHA-256 mismatch for {destination.name}: "
                    f"expected {expected_sha256}, got {actual}. Investigate the source before retrying."
                )
        validate(path)

    if destination.exists():
        check(destination)
        return destination
    destination.parent.mkdir(parents=True, exist_ok=True)
    last_error = None
    for attempt in range(3):
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=destination.parent, suffix=".part", delete=False
            ) as output:
                temporary = Path(output.name)
                request = Request(url, headers={"User-Agent": "NYC-Taxi-Quality/1"})
                with urlopen(request, timeout=60) as response:
                    total = 0
                    while block := response.read(1024 * 1024):
                        output.write(block)
                        total += len(block)
                    length = response.headers.get("Content-Length")
                    if length is not None and total != int(length):
                        raise OSError("Incomplete download.")
            check(temporary)
            temporary.replace(destination)
            return destination
        except _ChecksumMismatch:
            raise
        except (OSError, HTTPException, ValueError, duckdb.Error) as error:
            last_error = error
            if attempt < 2:
                time.sleep(2 ** attempt)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
    raise RuntimeError(f"Unable to acquire {destination.name}: {last_error}") from last_error


def official_source(workspace: Path, month: str, *, expected_sha256: str | None = None) -> Path:
    parse_month(month)
    return download(
        TLC_TRIPS.format(month=month),
        workspace / "raw" / f"yellow_tripdata_{month}.parquet",
        validate_parquet,
        expected_sha256=expected_sha256,
    )


def official_zones(workspace: Path, *, expected_sha256: str | None = None) -> Path:
    return download(
        TLC_ZONES, workspace / "raw" / "taxi_zone_lookup.csv", read_zones,
        expected_sha256=expected_sha256,
    )
