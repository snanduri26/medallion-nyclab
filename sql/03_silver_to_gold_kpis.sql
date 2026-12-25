SELECT pickup_date,
       COUNT(*)                                           AS trip_count,
       CAST(SUM(total_amount) AS DECIMAL(14,2))           AS total_revenue,
       ROUND(AVG(fare_amount), 2)                         AS avg_fare,
       ROUND(AVG(trip_distance), 2)                       AS avg_distance,
       ROUND(AVG(tip_amount / NULLIF(fare_amount, 0)), 4) AS avg_tip_pct
FROM lakehouse.silver.nyc_taxi_trips
GROUP BY pickup_date
ORDER BY pickup_date
