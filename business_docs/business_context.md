# Konteks Bisnis

## Persona
**Tim Operasional / Efisiensi Armada** di perusahaan transportasi. Mereka ingin memahami pola permintaan perjalanan di NYC untuk menempatkan armada dengan lebih efisien, dan membandingkan model taxi konvensional dengan platform ride-hailing.

## Pertanyaan bisnis
1. **Di mana dan kapan permintaan tertinggi?** Lihat per zona, borough, hari, dan jam. *(Dashboard #1)*
2. **Dari mana pendapatan datang?** Lihat per layanan, metode pembayaran, dan trip bandara. *(Dashboard #2)*
3. **Apakah pembayaran driver HV-FHV adil?** Bandingkan pay vs tarif penumpang, per mil, per jam, dan Uber vs Lyft. *(Dashboard #3)*
4. **Di zona dan jam mana armada menganggur atau kurang?** *(Dashboard #4)*

## Keterbatasan data (penting dikomunikasikan)
- **Tidak ada ID driver atau kendaraan** di data publik. `vendor_id` adalah penyedia teknologi argometer, bukan mobil. Waktu idle driver yang sebenarnya **tidak bisa dihitung**. Sebagai gantinya dipakai proxy `net_supply = dropoff - pickup` per zona per jam.
  - Asumsi proxy: mobil yang baru menurunkan penumpang tersedia di zona itu, dan semua mobil bisa melayani semua pickup.
  - Titik buta: pergerakan di dalam satu jam tidak terlihat.
- **FHV tidak punya data tarif** sama sekali, jadi hanya bisa menjawab pertanyaan "di mana" dan "kapan".
- **FHV sering tanpa lokasi pickup.** Baris itu tetap masuk `trip_fact` dengan `zone_key = -1`, tapi tidak muncul di peta.
- **Green Taxi tidak punya kolom airport_fee.** Flag bandara diturunkan dari zona (EWR, JFK, LGA).
- **HV-FHV tidak tersedia di BigQuery public dataset, dan FHV di sana hanya sampai 2017**, jadi keduanya diambil dari file resmi TLC agar periodenya sama dengan Yellow/Green (mulai 2022).

## Ruang lingkup
- **Masuk**: Yellow, Green, FHV, dan HV-FHV; batch bulanan; dashboard 1–4; laporan kualitas data dari quarantine.
- **Tidak masuk**: streaming real-time, prediksi permintaan (ML), dan data cuaca. Ketiganya bisa jadi pengembangan berikutnya.
