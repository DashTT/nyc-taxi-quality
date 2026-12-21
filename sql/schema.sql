CREATE TABLE IF NOT EXISTS dim_zone (
    location_id INTEGER PRIMARY KEY,
    borough VARCHAR NOT NULL,
    zone VARCHAR NOT NULL,
    service_zone VARCHAR
);

CREATE TABLE IF NOT EXISTS ingest_manifest (
    source_month DATE PRIMARY KEY,
    source_sha256 VARCHAR NOT NULL,
    zone_sha256 VARCHAR NOT NULL,
    rules_version VARCHAR NOT NULL,
    source_rows BIGINT NOT NULL,
    valid_rows BIGINT NOT NULL,
    rejected_rows BIGINT NOT NULL,
    loaded_at TIMESTAMP DEFAULT current_timestamp,
    CHECK (source_rows = valid_rows + rejected_rows)
);

-- Earlier loads have no independent alert total. Leave those values unknown.
ALTER TABLE ingest_manifest ADD COLUMN IF NOT EXISTS original_alerts BIGINT;

CREATE TABLE IF NOT EXISTS fact_trip (
    source_month DATE NOT NULL,
    source_row BIGINT NOT NULL,
    vendor_id INTEGER NOT NULL,
    pickup_at TIMESTAMP NOT NULL,
    dropoff_at TIMESTAMP NOT NULL,
    passenger_count INTEGER,
    trip_distance DOUBLE NOT NULL,
    pickup_zone_id INTEGER NOT NULL REFERENCES dim_zone(location_id),
    dropoff_zone_id INTEGER NOT NULL REFERENCES dim_zone(location_id),
    payment_type INTEGER NOT NULL,
    fare_amount DECIMAL(18, 2) NOT NULL,
    total_amount DECIMAL(18, 2) NOT NULL,
    airport_fee DECIMAL(18, 2),
    cbd_congestion_fee DECIMAL(18, 2),
    PRIMARY KEY (source_month, source_row)
);

CREATE TABLE IF NOT EXISTS rejected_trip (
    source_month DATE NOT NULL,
    source_row BIGINT NOT NULL,
    reasons VARCHAR[] NOT NULL,
    PRIMARY KEY (source_month, source_row)
);

CREATE OR REPLACE VIEW monthly_zone_summary AS
SELECT
    t.source_month,
    z.location_id AS pickup_zone_id,
    z.borough,
    z.zone,
    COUNT(*) AS trips,
    SUM(t.total_amount) AS total_amount,
    -- Sum in decimal so scan order cannot change the result at a rounding tie.
    -- DuckDB returns a DOUBLE from AVG, so round the mean in decimal as well.
    ROUND(AVG(t.trip_distance::DECIMAL(38, 12))::DECIMAL(38, 12), 3)::DOUBLE AS avg_trip_miles
FROM fact_trip t
JOIN dim_zone z ON t.pickup_zone_id = z.location_id
GROUP BY ALL;
