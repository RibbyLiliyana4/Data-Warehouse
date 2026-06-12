"""
main.py — Dispatcher: Mengirim semua task ETL ke RabbitMQ
Perbaikan:
  - Pengecekan koneksi RabbitMQ sebelum dispatch
  - Logging progress yang lebih informatif
  - Petunjuk refresh Materialized View setelah ETL selesai
"""

from tasks import fetch_nasa_neo_task
from datetime import datetime, timedelta

# kombu adalah dependency bawaan Celery, tidak perlu install terpisah
try:
    from kombu import Connection
    KOMBU_AVAILABLE = True
except ImportError:
    KOMBU_AVAILABLE = False

# ─────────────────────────────────────────────
# KONFIGURASI
# ─────────────────────────────────────────────
START_DATE = datetime(2024, 1, 1)
END_DATE   = datetime(2024, 12, 31)
BROKER_URL = 'amqp://guest:guest@localhost:5672//'

print("=" * 60)
print(" NASA NEO — ETL DISPATCHER")
print(f" Periode: {START_DATE.date()} → {END_DATE.date()}")
print("=" * 60)

# ─────────────────────────────────────────────
# CEK KONEKSI RABBITMQ DULU
# ─────────────────────────────────────────────
print("\n[0] Mengecek koneksi ke RabbitMQ...")
if KOMBU_AVAILABLE:
    try:
        with Connection(BROKER_URL) as conn:
            conn.ensure_connection(max_retries=3)
        print("   ✓ RabbitMQ terhubung.")
    except Exception as e:
        print(f"   ✗ GAGAL terhubung ke RabbitMQ: {e}")
        print("   Pastikan RabbitMQ sudah berjalan: sudo service rabbitmq-server start")
        exit(1)
else:
    print("   (kombu tersedia via Celery — lanjut dispatch)")

# ─────────────────────────────────────────────
# BUAT JADWAL 7-HARIAN (sesuai limit NASA API)
# ─────────────────────────────────────────────
print("\n[1] Membuat jadwal ETL per 7 hari...")
date_ranges   = []
current_start = START_DATE

while current_start <= END_DATE:
    current_end = current_start + timedelta(days=6)
    if current_end > END_DATE:
        current_end = END_DATE
    date_ranges.append((
        current_start.strftime('%Y-%m-%d'),
        current_end.strftime('%Y-%m-%d')
    ))
    current_start = current_end + timedelta(days=1)

print(f"   ✓ Total: {len(date_ranges)} chunk minggu")

# ─────────────────────────────────────────────
# DISPATCH SEMUA TASK KE RABBITMQ (ASYNCHRONOUS)
# ─────────────────────────────────────────────
print(f"\n[2] Mengirim {len(date_ranges)} task ke RabbitMQ...")
print("-" * 60)

task_ids = []
for i, (start, end) in enumerate(date_ranges, 1):
    result = fetch_nasa_neo_task.delay(start, end)
    task_ids.append(result.id)
    print(f"   [{i:02d}/{len(date_ranges)}] Task {result.id[:8]}... → {start} s/d {end}")

print("-" * 60)
print(f"\n✅ {len(task_ids)} task berhasil dikirim ke RabbitMQ!")
print("   Monitor progress di terminal Celery Worker.")
print("\nCatatan: Setelah semua task selesai, jalankan perintah berikut")
print("untuk me-refresh Materialized View:")
print("\n   psql -U postgres -d uas_dw -c \"SELECT refresh_all_materialized_views();\"")
print("\nKemudian jalankan dashboard:")
print("\n   python dashboard.py")
