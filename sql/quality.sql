SELECT
    normalized.*,
    list_filter([
        CASE WHEN vendor_id IS NULL OR vendor_id NOT IN (1, 2, 6, 7)
            THEN 'invalid_vendor' END,
        CASE WHEN pickup_at IS NULL OR dropoff_at IS NULL
            THEN 'missing_or_unparseable_timestamp' END,
        CASE WHEN pickup_at < CAST(? AS DATE)
            OR pickup_at >= CAST(? AS DATE) + INTERVAL 1 MONTH
            THEN 'pickup_outside_source_month' END,
        CASE WHEN dropoff_at <= pickup_at OR dropoff_at > pickup_at + INTERVAL 24 HOUR
            THEN 'invalid_trip_duration' END,
        CASE WHEN trip_distance IS NULL OR NOT isfinite(trip_distance) OR trip_distance <= 0
            THEN 'invalid_trip_distance' END,
        CASE WHEN pickup_zone.location_id IS NULL THEN 'invalid_pickup_zone' END,
        CASE WHEN dropoff_zone.location_id IS NULL THEN 'invalid_dropoff_zone' END,
        CASE WHEN payment_type IS NULL OR payment_type NOT IN (0, 1, 2, 3, 4, 5, 6)
            THEN 'invalid_payment_type' END,
        CASE WHEN passenger_count IS NOT NULL
            AND (NOT isfinite(passenger_count) OR passenger_count != trunc(passenger_count)
                OR passenger_count < 0 OR passenger_count > 8)
            THEN 'invalid_passenger_count' END,
        CASE WHEN fare_amount IS NULL OR total_amount IS NULL
            OR fare_amount < 0 OR total_amount < 0
            THEN 'invalid_required_amount' END,
        CASE WHEN airport_fee < 0 OR cbd_congestion_fee < 0
            OR invalid_airport_fee OR invalid_cbd_fee
            THEN 'invalid_optional_fee' END,
        CASE WHEN invalid_passenger_encoding THEN 'unparseable_passenger_count' END
    ], reason -> reason IS NOT NULL) AS reasons
FROM normalized
LEFT JOIN dim_zone pickup_zone
    ON normalized.pickup_zone_id = pickup_zone.location_id
LEFT JOIN dim_zone dropoff_zone
    ON normalized.dropoff_zone_id = dropoff_zone.location_id;
