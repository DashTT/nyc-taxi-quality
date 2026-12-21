-- Count each rejected source position once, before expanding its reasons.
WITH manifests AS (
    -- Supply a nullable column when reading an older warehouse without a migration.
    SELECT * FROM ingest_manifest
    UNION ALL BY NAME
    SELECT NULL::BIGINT AS original_alerts WHERE FALSE
), positions AS (
    -- The two tables together must cover every position from 1 to N exactly once.
    SELECT source_month, COUNT(*) FILTER (WHERE accepted) AS valid_rows,
           MIN(source_row) AS first_row, MAX(source_row) AS last_row,
           COUNT(DISTINCT source_row) AS distinct_rows
    FROM (
        SELECT source_month, source_row, TRUE AS accepted FROM fact_trip
        UNION ALL
        SELECT source_month, source_row, FALSE AS accepted FROM rejected_trip
    )
    GROUP BY source_month
), rejected AS (
    SELECT source_month, COUNT(*) AS rejected_rows,
           HISTOGRAM(len(reasons)) AS rows_by_reason_count,
           COUNT(*) FILTER (WHERE len(reasons) > 1) AS multi_reason_rows,
           SUM(len(reasons)) AS alerts
    FROM rejected_trip
    GROUP BY source_month
), expanded AS (
    -- Independently recover the numerator from the individual rule alerts.
    SELECT source_month, COUNT(DISTINCT source_row) AS flagged_rows,
           COUNT(reason) AS alerts, HISTOGRAM(reason) AS rejection_reasons
    FROM rejected_trip, UNNEST(reasons) AS flags(reason)
    GROUP BY source_month
), monthly AS (
    SELECT m.source_month, m.source_sha256, m.zone_sha256, m.rules_version,
           m.source_rows, m.valid_rows, m.rejected_rows,
           COALESCE(e.rejection_reasons, MAP()) AS rejection_reasons,
           COALESCE(r.rows_by_reason_count, MAP()) AS rows_by_reason_count,
           COALESCE(r.multi_reason_rows, 0) AS multi_reason_rows,
           COALESCE(r.alerts, 0) AS alerts,
           m.source_rows > 0
               AND m.source_rows = m.valid_rows + m.rejected_rows
               AND p.first_row = 1 AND p.last_row = m.source_rows
               AND p.distinct_rows = m.source_rows
               AND m.valid_rows = p.valid_rows
               AND m.rejected_rows = COALESCE(r.rejected_rows, 0)
               AND m.rejected_rows = COALESCE(e.flagged_rows, 0)
               AND (m.original_alerts IS NULL OR m.original_alerts = COALESCE(r.alerts, 0))
               AND COALESCE(r.alerts, 0) = COALESCE(e.alerts, 0) AS reconciled
    FROM manifests m
    LEFT JOIN positions p USING (source_month)
    LEFT JOIN rejected r USING (source_month)
    LEFT JOIN expanded e USING (source_month)
)
-- Both rates use all source rows. Compute the gap before rounding.
SELECT *, alerts - rejected_rows AS extra_alerts,
       ROUND(100.0 * rejected_rows / NULLIF(source_rows, 0), 2) AS rejected_pct,
       ROUND(100.0 * alerts / NULLIF(source_rows, 0), 2) AS alerts_per_100_rows,
       ROUND(100.0 * (alerts - rejected_rows) / NULLIF(source_rows, 0), 2) AS difference_pp,
       ROUND(100.0 * (alerts - rejected_rows) / NULLIF(rejected_rows, 0), 2) AS relative_excess_pct
FROM monthly
ORDER BY source_month;
