# Laporan profiling

Laporan dibuat dengan perintah:

```
docker compose exec airflow-scheduler python -m src.main profile --service yellow --month 2022-01
```

Hasilnya `<service>_<month>_profile.md` muncul di folder ini. Setelah membaca laporan, isi bagian **Catatan analis**: aturan mana yang dikarantina, mana yang diisi default, dan alasannya. Catatan itulah dasar aturan di `config/pipeline_config.yaml` dan `src/transformation/rules.py`.
