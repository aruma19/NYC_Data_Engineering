# Kebutuhan Laporan Q1

| # | Dashboard | Pertanyaan | Metrik | Filter | Fact |
|---|---|---|---|---|---|
| 1 | Trip Analysis | Kapan dan di mana trip terbanyak? | jumlah trip, rata-rata jarak, durasi, dan kecepatan | bulan, layanan, borough, hari, jam | trip_fact |
| 2 | Revenue | Berapa pendapatan dan dari mana? | total revenue, revenue per trip, % tip, share metode bayar, revenue trip bandara | bulan, layanan, metode bayar, bandara | revenue_fact |
| 3 | Driver Payout Fairness | Berapa bagian driver dari uang penumpang? | driver_pay/fare, pay per mile, pay per hour, waktu tunggu | bulan, platform (Uber/Lyft), borough | hvfhv_driver_payout_fact |
| 4 | Fleet Idle / Supply-Demand | Zona dan jam mana yang kelebihan atau kekurangan mobil? | pickup, dropoff, net_supply | bulan, layanan, borough, jam | zone_supply_demand_fact |
| 5 | Data Health | Seberapa bersih data yang masuk? | rejection rate per aturan, tren volume | layanan, bulan | pipeline_control.error_summary, v_run_monitoring |

**Definisi metrik**
- **Revenue** = `sum(total_amount)` dari `revenue_fact`.
- **Tip %** = `sum(tip_amount) / sum(fare_amount)`, hanya untuk pembayaran kartu (`payment_type_key = 1`), karena tip tunai tidak tercatat.
- **Rejection rate** = `error_count / source_count`.
