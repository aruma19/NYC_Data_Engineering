-- =============================================================================
-- Query HiveQL untuk 4 dashboard (Superset SQL Lab -> Save dataset).
-- Database: nyc_gold. Filter load_month memanfaatkan partition pruning.
--
-- Aturan penulisan supaya aman dipakai sebagai dataset Superset:
--   * Setiap kolom diberi alias eksplisit (AS nama). Tanpa alias, Hive bisa
--     menamai kolom "d.day_name" dan grafik Superset gagal.
--   * TIDAK diakhiri titik koma. Salin satu blok query per dataset.
--   * Label kategori yang perlu urutan tertentu diberi awalan angka
--     ("1. Monday", "00-02 mil"), karena Superset mengurutkan sumbu X sesuai abjad.
-- =============================================================================


-- ---------------------------------------------- Dashboard #1 Trip Analysis
-- Dataset: trip_heatmap_hari_jam  | Heatmap: X hour, Y day_label, Metric SUM(trips),
--   Sort Y Axis = Axis descending (Senin di atas)
-- day_label "1. Monday" ... "7. Sunday": angka di depan membuat urutan abjad = urutan hari.
-- (day_of_week di date_dim: 1 = Minggu, jadi digeser supaya Senin = 1)
SELECT CONCAT(CAST(PMOD(d.day_of_week + 5, 7) + 1 AS STRING), '. ', d.day_name) AS day_label,
       d.day_name AS day_name, d.day_of_week AS day_of_week, t.hour AS hour,
       COUNT(*) AS trips
FROM nyc_gold.trip_fact f
JOIN nyc_gold.date_dim d ON f.pickup_date_key = d.date_key
JOIN nyc_gold.time_dim t ON f.pickup_time_key = t.time_key
WHERE f.load_month = '2022-01'
GROUP BY d.day_name, d.day_of_week, t.hour


-- Dataset: trip_top_zona  | Bar Chart: X zone_label, Metric SUM(trips), Dimension service_type_code, Stacked
-- 15 zona dengan total trip terbanyak (semua layanan), dipecah per layanan.
-- zone_label "01. LaGuardia Airport": Superset mengurutkan sumbu X sesuai abjad
-- kalau ada Dimension, jadi nomor peringkat di depan menjaga urutan terbanyak -> tersedikit.
-- Zona 'Unknown' (FHV sering tanpa lokasi pickup) dikeluarkan supaya tidak mendominasi.
WITH per_zone_service AS (
  SELECT f.pu_zone_key AS zone_key, s.service_type_code AS service_type_code,
         COUNT(*) AS trips,
         AVG(f.trip_distance_miles) AS avg_miles,
         AVG(f.trip_duration_min) AS avg_minutes
  FROM nyc_gold.trip_fact f
  JOIN nyc_gold.service_type_dim s ON f.service_type_key = s.service_type_key
  JOIN nyc_gold.zone_dim z0 ON f.pu_zone_key = z0.zone_key
  WHERE f.load_month = '2022-01' AND z0.zone_name <> 'Unknown'
  GROUP BY f.pu_zone_key, s.service_type_code
),
zone_rank AS (
  SELECT zone_key, ROW_NUMBER() OVER (ORDER BY total_trips DESC) AS rnk
  FROM (SELECT zone_key, SUM(trips) AS total_trips FROM per_zone_service GROUP BY zone_key) tot
)
SELECT CONCAT(LPAD(CAST(r.rnk AS STRING), 2, '0'), '. ', z.zone_name) AS zone_label,
       r.rnk AS zone_rank, z.borough AS borough, z.zone_name AS zone_name,
       p.service_type_code AS service_type_code,
       p.trips AS trips,
       ROUND(p.avg_miles, 2) AS avg_miles,
       ROUND(p.avg_minutes, 1) AS avg_minutes
FROM per_zone_service p
JOIN zone_rank r ON p.zone_key = r.zone_key
JOIN nyc_gold.zone_dim z ON p.zone_key = z.zone_key
WHERE r.rnk <= 15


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


-- Dataset: revenue_bandara_tip  | Table (Raw records), urutkan service_type, is_airport_trip
-- % tip hanya dari pembayaran kartu (payment_type_key = 1), karena tip tunai tidak tercatat.
SELECT f.service_type AS service_type, f.is_airport_trip AS is_airport_trip,
       ROUND(SUM(f.total_amount), 2) AS revenue,
       ROUND(100 * SUM(CASE WHEN f.payment_type_key = 1 THEN f.tip_amount END)
                 / SUM(CASE WHEN f.payment_type_key = 1 THEN f.fare_amount END), 2) AS tip_pct_card
FROM nyc_gold.revenue_fact f
WHERE f.load_month = '2022-01'
GROUP BY f.service_type, f.is_airport_trip


-- -------------------------------------- Dashboard #3 Driver Payout Fairness
-- Dataset: payout_platform  | Table (Raw records), urutkan trips menurun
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
-- Label diberi nol di depan ("00-02 mil") supaya urutan abjad = urutan jarak.
SELECT pl.platform_name AS platform_name,
       CASE WHEN f.trip_miles < 2 THEN '00-02 mil' WHEN f.trip_miles < 5 THEN '02-05 mil'
            WHEN f.trip_miles < 10 THEN '05-10 mil' ELSE '10+ mil' END AS miles_bucket,
       ROUND(AVG(f.driver_pay_per_mile), 2) AS pay_per_mile,
       ROUND(AVG(f.driver_pay_to_fare_ratio), 3) AS pay_to_fare
FROM nyc_gold.hvfhv_driver_payout_fact f
JOIN nyc_gold.platform_dim pl ON f.platform_key = pl.platform_key
WHERE f.load_month = '2022-01'
GROUP BY pl.platform_name,
         CASE WHEN f.trip_miles < 2 THEN '00-02 mil' WHEN f.trip_miles < 5 THEN '02-05 mil'
            WHEN f.trip_miles < 10 THEN '05-10 mil' ELSE '10+ mil' END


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
