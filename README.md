# NYC Yellow Taxi data quality pipeline

I built a Python and DuckDB pipeline to compare NYC pickup zones by trip count, total charges and average distance. Records with zero miles or negative fares can skew those comparisons, so I check each trip before it enters the [monthly summary](sql/schema.sql).

A trip can fail several [checks](#inclusion-rules). The pipeline excludes it once and logs a separate alert for each failed check. That lets me count how many trips I left out and still explain why.

I ran the pipeline on **3,066,766 records** from the NYC Taxi and Limousine Commission (TLC) for January 2023. The **68,145 rejected records** generated **75,876 alerts**. Counting each alert as a separate trip would have overstated rejections by **11.34%**.

[Run January](#reproduce-january-2023) · [Trace a rejected row](#trace-a-rejected-row) · [Inspect the SQL](sql/quality.sql) · [Read the tests](tests/test_pipeline.py)

![The January rejection rate was 2.22%. There were 2.47 failed checks per 100 rows.](docs/rejection-audit.svg)

## Why the counts differ

Of the excluded records, **7,297** failed more than one check. Each double failure adds one extra alert, and each triple failure adds two.

| Reasons per rejected row | Rejected rows | Alerts | Extra alerts |
| ---: | ---: | ---: | ---: |
| 1 | 60,848 | 60,848 | 0 |
| 2 | 6,863 | 13,726 | 6,863 |
| 3 | 434 | 1,302 | 868 |
| **Total** | **68,145** | **75,876** | **7,731** |

For the rejection rate, I divide rejected rows by all input rows. That gives **2.22%**. Using alerts in the numerator would give 2.47%, a difference of 0.25 percentage points.

## Inside a monthly load

I use the month and the row’s position in the source file as a key. This lets me trace a rejection back to the exact record in that release, even when the trip fields are unusable.

```text
Monthly trips + zone lookup
           │
     Normalize fields
     Apply SQL rules
           │
           ├── fact_trip        2,998,621 rows  →  valid_trips.parquet
           └── rejected_trip       68,145 rows  →  rejected_trips.parquet
```

The [loader](nyc_taxi_quality/pipeline.py) normalizes column names, casts amounts to decimals and checks both locations against the zone catalog. Missing required columns or ambiguous names stop the load. The [validation query](sql/quality.sql) routes rows with an empty list of failures to `fact_trip` and stores the rest in `rejected_trip`.

Before committing, the [audit query](sql/analysis.sql) checks that the two tables account for every source position exactly once and that the totals match the load manifest. A mismatch rolls back the transaction.

After commit, the loader verifies both Parquet exports against DuckDB, including schemas and row contents. I ran the January load twice. The second run **inserted zero rows** and verified both exports. A retry can also finish an interrupted export without reloading the month.

## Inclusion rules

| Field | Inclusion rule |
| --- | --- |
| Timestamps | Both available, pickup in the source month, duration greater than zero and at most 24 hours |
| Locations | Both IDs match the zone catalog, with no fractional IDs |
| Categories | Vendor in 1, 2, 6 or 7 and payment type in 0 through 6 |
| Distance | Finite and positive |
| Passenger count | Missing or an integer from zero to eight |
| Amounts | Parseable, nonnegative fare and total, with the same checks for optional fees when supplied |

These rules define which trips enter all three zone metrics. Records that fall outside them may still be useful for other analyses, such as reconciling fare adjustments.

## Reproduce January 2023

From the repository root, use an active Python 3.13 virtual environment. The only dependency is DuckDB 1.4.3.

```bash
python -m pip install -r requirements.txt
python -m nyc_taxi_quality --workspace data/review reproduce
```

On the first run, [the downloader](nyc_taxi_quality/source.py) fetches the [trip file](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet) and [zone lookup](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv) from NYC TLC. It checks the file structure and SHA-256 hashes before caching either file in `data/review/raw/`. The loader compares the January results with the [reference counts and rates](nyc_taxi_quality/__main__.py) before committing.

Look for `"verified": true` and the snapshot path in the JSON output. The snapshot under `data/review/silver/2023-01/` contains both Parquet files and `report.json`.

| January 2023 input | Expected SHA-256 |
| --- | --- |
| Yellow Taxi trips | `32df6f67578fa86c484a6b5ef23a5281992ff085521082340b0f9e5889e9a572` |
| Zone lookup | `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed` |

An interrupted download leaves no partial file in the cache. A checksum mismatch stops the run and preserves the existing file for inspection.

### Rerun January offline

Once the first load succeeds, keep both TLC files in `data/review/raw/` and run the same command again.

```bash
python -m nyc_taxi_quality --workspace data/review reproduce
```

Expect `"status": "skipped"` and `"verified": true`. The loader checks the cached files, reconciles all 3,066,766 rows and verifies both exports without inserting any trips.

## Trace a rejected row

To see how three alerts become one exclusion, inspect one of the 434 records that failed three checks. Row **23,781** in the January file lists a distance of zero miles, a fare of −$3.00 and an airport fee of −$1.25. The pipeline excludes it from all three metrics for pickup zone 132.

Open `data/review/warehouse.duckdb` in DuckDB from the repository root. This query joins the stored rejection to the original record. DuckDB numbers Parquet rows from zero, so the join adds one to match the loader.

```sql
SELECT r.source_row, t.PULocationID, t.trip_distance, t.fare_amount, t.airport_fee, r.reasons
FROM rejected_trip AS r
JOIN read_parquet('data/review/raw/yellow_tripdata_2023-01.parquet', file_row_number = true) AS t
  ON r.source_row = t.file_row_number + 1
WHERE r.source_month = DATE '2023-01-01' AND r.source_row = 23781;
```

The query returns a single row whose `reasons` list contains `invalid_trip_distance`, `invalid_required_amount` and `invalid_optional_fee`.

To check the same distinction across the whole month, run the [audit](sql/analysis.sql) on the stored data.

```bash
python -m nyc_taxi_quality --workspace data/review audit 2023-01
```

The audit expands the reason lists into 75,876 alerts and checks that they still refer to exactly 68,145 distinct source positions. It rounds only the final rates. For months with no rejections, the rate and gap are zero and the relative excess is undefined (`null`).

## Process other months

Use `run` for a month of your choice. It can download the TLC files or read local copies.

```bash
python -m nyc_taxi_quality --workspace data/tlc run 2023-01 --export
python -m nyc_taxi_quality --workspace data/tlc audit 2023-01
python -m nyc_taxi_quality --workspace data/tlc report 2023-01
python -m nyc_taxi_quality --workspace data/tlc export 2023-01
```

Replace `2023-01` with the month you want to load. For local inputs, append `--input /path/to/trips.parquet --zones /path/to/taxi_zone_lookup.csv` to `run`. Only `reproduce` enforces the January reference. Use one writer per workspace.

| When something changes | Loader behavior |
| --- | --- |
| Same source hash, zone hash and rule version | Recheck the stored month and skip the insert. Older manifests without an alert baseline still support row checks. Reload in a fresh workspace to establish that baseline. |
| Different trip file or rule version | Require `--replace`. A failed transaction leaves the previous month intact. |
| Different zone lookup | Require a new workspace because all months share the same catalog. |
| Snapshot already exists | Verify its manifest and both Parquet files against DuckDB. A mismatch stops the export. |

`report` returns the snapshot manifest fields. `audit` adds the row and alert comparison. `export` creates or verifies the snapshot identified by the two file hashes and rule version.

## Run the tests

[CI](.github/workflows/test.yml) runs the same [tests](tests/test_pipeline.py) without downloading TLC files.

```bash
python -m unittest discover -s tests -v
```

## Original project and attribution

I worked on several stages of a team study of NYC taxi trips using CRISP-DM. **Nathaly Villenas** wrote the original notebooks, which covered a longer period and used different rules.

For this repository, I built the monthly loader, designed the DuckDB tables and wrote the SQL audit that separates rejected trips from failed checks. I also added the January reference run so anyone can verify the results against the source files.

The original copyright notice and MIT terms are preserved in [LICENSE](LICENSE). The [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) provides the trip records and zone lookup separately. Raw files, DuckDB warehouses and exported snapshots stay outside version control.
