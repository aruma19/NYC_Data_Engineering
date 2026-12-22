# Konfigurasi tambahan Superset (di-mount ke /app/pythonpath, otomatis dibaca).
# SECRET_KEY tetap diambil dari env SUPERSET_SECRET_KEY oleh config bawaan.

import threading

from pyhive import hive

# HiveServer2 di image ini memakai Tez "local mode": semua query berjalan di satu
# JVM, dan Tez local mode TIDAK aman untuk query paralel (query saling tertukar
# file input -> "Invalid input path", OutOfMemory, atau macet). Dashboard memuat
# semua chart bersamaan, jadi di sini query ke Hive dibuat antre satu per satu:
# setiap execute ditunggu sampai selesai (bukan async) di bawah satu lock.
_HIVE_LOCK = threading.Lock()
_original_execute = hive.Cursor.execute


def _serial_execute(self, operation, parameters=None, **kwargs):
    kwargs.pop("async", None)
    kwargs.pop("async_", None)
    with _HIVE_LOCK:
        return _original_execute(self, operation, parameters, async_=False)


hive.Cursor.execute = _serial_execute

# Query Hive (Tez local mode) bisa butuh >60 detik saat banyak chart dimuat
# bersamaan; default Superset memutus request setelah 60 detik.
SUPERSET_WEBSERVER_TIMEOUT = 300
SQLLAB_TIMEOUT = 300
SQLLAB_ASYNC_TIME_LIMIT_SEC = 300

# Simpan hasil query chart di disk selama 24 jam. Data Gold hanya berubah
# sebulan sekali, jadi membuka dashboard berikutnya tidak perlu query Hive lagi.
# Setelah pipeline dijalankan ulang: dashboard -> menu "..." -> Force refresh.
_ONE_DAY = 60 * 60 * 24

CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": "/app/superset_home/cache/meta",
    "CACHE_DEFAULT_TIMEOUT": _ONE_DAY,
}
DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": "/app/superset_home/cache/data",
    "CACHE_DEFAULT_TIMEOUT": _ONE_DAY,
}
