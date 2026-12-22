-- =============================================================================
-- Query HiveQL untuk 4 dashboard (Superset SQL Lab -> Save dataset).
-- Database: nyc_gold. Filter load_month memanfaatkan partition pruning.
--
-- Aturan penulisan supaya aman dipakai sebagai dataset Superset:
--   * Setiap kolom diberi alias eksplisit (AS nama). Tanpa alias, Hive bisa
--     menamai kolom "d.day_name" dan grafik Superset gagal.
--   * TIDAK diakhiri titik koma. Salin satu blok query per dataset.
-- =============================================================================


-- ---------------------------------------------- Dashboard #1 Trip Analysis
-- Dataset: trip_heatmap_hari_jam  | Heatmap: X hour, Y day_name, Metric SUM(trips)
SELECT d.day_name AS day_name, d.day_of_week AS day_of_week, t.hour AS hour,
       COUNT(*) AS trips
FROM nyc_gold.trip_fact f
JOIN nyc_gold.date_dim d ON f.pickup_date_key = d.date_key
JOIN nyc_gold.time_dim t ON f.pickup_time_key = t.time_key
WHERE f.load_month = '2022-01'
GROUP BY d.day_name, d.day_of_week, t.hour


-- Dataset: trip_top_zona  | Bar Chart: X zone_name, Metric SUM(trips), Dimension service_type_code
-- Zona 'Unknown' (FHV sering tanpa lokasi pickup) dikeluarkan supaya tidak mendominasi.
SELECT s.service_type_code AS service_type_code, z.borough AS borough, z.zone_name AS zone_name,
       COUNT(*) AS trips,
       ROUND(AVG(f.trip_distance_miles), 2) AS avg_miles,
       ROUND(AVG(f.trip_duration_min), 1) AS avg_minutes
FROM nyc_gold.trip_fact f
JOIN nyc_gold.zone_dim z ON f.pu_zone_key = z.zone_key
JOIN nyc_gold.service_type_dim s ON f.service_type_key = s.service_type_key
WHERE f.load_month = '2022-01' AND z.zone_name <> 'Unknown'
GROUP BY s.service_type_code, z.borough, z.zone_name
ORDER BY trips DESC
LIMIT 15


-- ---------------------------------------------------- Dashboard #2 Revenue
-- Dataset: revenue_metode_bayar  | Bar Chart (stacked): X service_type, Metric SUM(revenue), Dimension payment_type_desc
SELECT f.load_month AS load_month, f.service_type AS service_type,
       p.payment_type_desc AS payment_type_desc,
       COUNT(*) AS trips,
       ROUND(SUM(f.total_amount), 2) AS revenue,
       ROUND(AVG(f.total_amount), 2) AS revenue_per_trip
FROM nyc_gold.revenue_fact f
JOIN nyc_gold.payment_type_dim p ON f.payment_type_key = p.payment_type_key
GROUP BY f.load_month, f.service_type, p.payment_type_desc


-- Dataset: revenue_bandara_tip  | Table (Raw records)
-- % tip hanya dari pembayaran kartu (payment_type_key = 1), karena tip tunai tidak tercatat.
SELECT f.service_type AS service_type, f.is_airport_trip AS is_airport_trip,
       ROUND(SUM(f.total_amount), 2) AS revenue,
       ROUND(100 * SUM(CASE WHEN f.payment_type_key = 1 THEN f.tip_amount END)
                 / SUM(CASE WHEN f.payment_type_key = 1 THEN f.fare_amount END), 2) AS tip_pct_card
FROM nyc_gold.revenue_fact f
WHERE f.load_month = '2022-01'
GROUP BY f.service_type, f.is_airport_trip


-- -------------------------------------- Dashboard #3 Driver Payout Fairness
-- Dataset: payout_platform  | Table (Raw records)
SELECT pl.platform_name AS platform_name,
       COUNT(*) AS trips,
       ROUND(AVG(f.driver_pay_to_fare_ratio), 3) AS avg_pay_to_fare,
       ROUND(PERCENTILE_APPROX(f.driver_pay_per_hour, 0.5), 2) AS median_pay_per_hour,
       ROUND(AVG(f.driver_pay_per_mile), 2) AS avg_pay_per_mile,
       ROUND(AVG(f.wait_time_sec) / 60, 1) AS avg_wait_min
FROM nyc_gold.hvfhv_driver_payout_fact f
JOIN nyc_gold.platform_dim pl ON f.platform_key = pl.platform_key
WHERE f.load_month = '2022-01'
GROUP BY pl.platform_name


-- Dataset: payout_bucket_jarak  | Bar Chart: X miles_bucket, Metric AVG(pay_per_mile), Dimension platform_name
-- Apakah trip pendek dibayar lebih adil per mil?
SELECT pl.platform_name AS platform_name,
       CASE WHEN f.trip_miles < 2 THEN '0-2' WHEN f.trip_miles < 5 THEN '2-5'
            WHEN f.trip_miles < 10 THEN '5-10' ELSE '10+' END AS miles_bucket,
       ROUND(AVG(f.driver_pay_per_mile), 2) AS pay_per_mile,
       ROUND(AVG(f.driver_pay_to_fare_ratio), 3) AS pay_to_fare
FROM nyc_gold.hvfhv_driver_payout_fact f
JOIN nyc_gold.platform_dim pl ON f.platform_key = pl.platform_key
WHERE f.load_month = '2022-01'
GROUP BY pl.platform_name,
         CASE WHEN f.trip_miles < 2 THEN '0-2' WHEN f.trip_miles < 5 THEN '2-5'
              WHEN f.trip_miles < 10 THEN '5-10' ELSE '10+' END


-- ------------------------------- Dashboard #4 Fleet Idle / Supply-Demand
-- Dataset: supply_demand_zona  | Table (Raw records), urutkan avg_net_supply menurun
-- net_supply tinggi = banyak mobil kosong (dropoff > pickup) di zona & jam itu.
SELECT z.borough AS borough, z.zone_name AS zone_name, f.hour_of_day AS hour_of_day,
       ROUND(AVG(f.pickup_count), 1) AS avg_pickups,
       ROUND(AVG(f.dropoff_count), 1) AS avg_dropoffs,
       ROUND(AVG(f.net_supply), 1) AS avg_net_supply
FROM nyc_gold.zone_supply_demand_fact f
JOIN nyc_gold.zone_dim z ON f.zone_key = z.zone_key
WHERE f.load_month = '2022-01' AND f.service_type = 'yellow'
GROUP BY z.borough, z.zone_name, f.hour_of_day
perbaikan