-- =============================================================================
-- Query HiveQL untuk 4 dashboard (jalankan di Superset SQL Lab atau beeline).
-- Database: nyc_gold. Filter load_month memanfaatkan partition pruning.
-- =============================================================================

-- ---------------------------------------------- Dashboard #1 Trip Analysis
-- Heatmap: jumlah trip per hari x jam
SELECT d.day_name, d.day_of_week, t.hour, COUNT(*) AS trips
FROM nyc_gold.trip_fact f
JOIN nyc_gold.date_dim d ON f.pickup_date_key = d.date_key
JOIN nyc_gold.time_dim t ON f.pickup_time_key = t.time_key
WHERE f.load_month = '2022-01'
GROUP BY d.day_name, d.day_of_week, t.hour
ORDER BY d.day_of_week, t.hour;

-- Top 15 zona pickup per layanan
SELECT s.service_type_code, z.borough, z.zone_name, COUNT(*) AS trips,
       ROUND(AVG(f.trip_distance_miles), 2) AS avg_miles,
       ROUND(AVG(f.trip_duration_min), 1) AS avg_minutes
FROM nyc_gold.trip_fact f
JOIN nyc_gold.zone_dim z ON f.pu_zone_key = z.zone_key
JOIN nyc_gold.service_type_dim s ON f.service_type_key = s.service_type_key
WHERE f.load_month = '2022-01'
GROUP BY s.service_type_code, z.borough, z.zone_name
ORDER BY trips DESC
LIMIT 15;

-- ---------------------------------------------------- Dashboard #2 Revenue
-- Revenue bulanan per layanan & metode bayar
SELECT f.load_month, f.service_type, p.payment_type_desc,
       COUNT(*) AS trips,
       ROUND(SUM(f.total_amount), 2) AS revenue,
       ROUND(AVG(f.total_amount), 2) AS revenue_per_trip
FROM nyc_gold.revenue_fact f
JOIN nyc_gold.payment_type_dim p ON f.payment_type_key = p.payment_type_key
GROUP BY f.load_month, f.service_type, p.payment_type_desc
ORDER BY f.load_month, revenue DESC;

-- Kontribusi trip bandara & % tip (kartu kredit saja)
SELECT f.service_type, f.is_airport_trip,
       ROUND(SUM(f.total_amount), 2) AS revenue,
       ROUND(100 * SUM(CASE WHEN f.payment_type_key = 1 THEN f.tip_amount END)
                 / SUM(CASE WHEN f.payment_type_key = 1 THEN f.fare_amount END), 2) AS tip_pct_card
FROM nyc_gold.revenue_fact f
WHERE f.load_month = '2022-01'
GROUP BY f.service_type, f.is_airport_trip;

-- -------------------------------------- Dashboard #3 Driver Payout Fairness
SELECT pl.platform_name,
       COUNT(*) AS trips,
       ROUND(AVG(f.driver_pay_to_fare_ratio), 3) AS avg_pay_to_fare,
       ROUND(PERCENTILE_APPROX(f.driver_pay_per_hour, 0.5), 2) AS median_pay_per_hour,
       ROUND(AVG(f.driver_pay_per_mile), 2) AS avg_pay_per_mile,
       ROUND(AVG(f.wait_time_sec) / 60, 1) AS avg_wait_min
FROM nyc_gold.hvfhv_driver_payout_fact f
JOIN nyc_gold.platform_dim pl ON f.platform_key = pl.platform_key
WHERE f.load_month = '2022-01'
GROUP BY pl.platform_name;

-- Pay per mile berdasarkan bucket jarak (apakah trip pendek dibayar lebih adil?)
SELECT pl.platform_name,
       CASE WHEN f.trip_miles < 2 THEN '0-2' WHEN f.trip_miles < 5 THEN '2-5'
            WHEN f.trip_miles < 10 THEN '5-10' ELSE '10+' END AS miles_bucket,
       ROUND(AVG(f.driver_pay_per_mile), 2) AS pay_per_mile,
       ROUND(AVG(f.driver_pay_to_fare_ratio), 3) AS pay_to_fare
FROM nyc_gold.hvfhv_driver_payout_fact f
JOIN nyc_gold.platform_dim pl ON f.platform_key = pl.platform_key
GROUP BY pl.platform_name,
         CASE WHEN f.trip_miles < 2 THEN '0-2' WHEN f.trip_miles < 5 THEN '2-5'
              WHEN f.trip_miles < 10 THEN '5-10' ELSE '10+' END;

-- ------------------------------- Dashboard #4 Fleet Idle / Supply-Demand
-- Zona x jam dengan kelebihan mobil kosong (net_supply tinggi) rata-rata per hari
SELECT z.borough, z.zone_name, f.hour_of_day,
       ROUND(AVG(f.pickup_count), 1) AS avg_pickups,
       ROUND(AVG(f.dropoff_count), 1) AS avg_dropoffs,
       ROUND(AVG(f.net_supply), 1) AS avg_net_supply
FROM nyc_gold.zone_supply_demand_fact f
JOIN nyc_gold.zone_dim z ON f.zone_key = z.zone_key
WHERE f.load_month = '2022-01' AND f.service_type = 'yellow'
GROUP BY z.borough, z.zone_name, f.hour_of_day
ORDER BY avg_net_supply DESC
LIMIT 20;
