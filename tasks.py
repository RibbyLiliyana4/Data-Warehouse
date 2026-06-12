import pandas as pd
import numpy as np
import requests
from sqlalchemy import create_engine, text
from celery import Celery

# ─────────────────────────────────────────────
# 1. KONEKSI CELERY → RABBITMQ
# ─────────────────────────────────────────────
app = Celery('nasa_etl', broker='amqp://guest:guest@localhost:5672//')

# ─────────────────────────────────────────────
# 2. KONEKSI DATA WAREHOUSE (PostgreSQL)
# ─────────────────────────────────────────────
DB_URL = 'postgresql+psycopg2://postgres:ribbyuki@localhost:5432/uas_dw2'
engine = create_engine(DB_URL)

# ─────────────────────────────────────────────
# TRANSFORM HELPER: Anomaly Detection & Logging
# ─────────────────────────────────────────────
def detect_and_log_anomalies(df: pd.DataFrame, period_label: str) -> pd.DataFrame:
    anomaly_report = []

    # ── (a) NULL / Missing Value Check ──────────────────────────────
    null_counts = df.isnull().sum()
    null_cols = null_counts[null_counts > 0]
    if not null_cols.empty:
        anomaly_report.append(f"  [ANOMALI NULL] Kolom bermasalah: {null_cols.to_dict()}")
    # Drop baris yang null pada kolom kritis
    critical_cols = ['asteroid_id', 'name', 'close_approach_date',
                     'miss_distance_km', 'relative_velocity_km_h']
    before = len(df)
    df = df.dropna(subset=critical_cols)
    if len(df) < before:
        anomaly_report.append(f"  [FIX NULL] Dihapus {before - len(df)} baris dengan nilai null kritis.")

    # ── (b) Nilai Fisik Tidak Valid (Negatif) ────────────────────────
    physical_cols = ['miss_distance_km', 'relative_velocity_km_h',
                     'estimated_diameter_min_km', 'estimated_diameter_max_km',
                     'absolute_magnitude_h']
    for col in physical_cols:
        if col in df.columns:
            neg_mask = df[col] < 0
            if neg_mask.any():
                anomaly_report.append(f"  [ANOMALI NEGATIF] {neg_mask.sum()} baris di '{col}' bernilai negatif — dihapus.")
                df = df[~neg_mask]

    # ── (c) Diameter Inconsistency (min > max) ───────────────────────
    incon_mask = df['estimated_diameter_min_km'] > df['estimated_diameter_max_km']
    if incon_mask.any():
        anomaly_report.append(f"  [ANOMALI DIAMETER] {incon_mask.sum()} baris: diameter_min > diameter_max — swap dilakukan.")
        # Swap, jangan hapus — data tetap salvageable
        df.loc[incon_mask, ['estimated_diameter_min_km', 'estimated_diameter_max_km']] = \
            df.loc[incon_mask, ['estimated_diameter_max_km', 'estimated_diameter_min_km']].values

    # ── (d) Outlier Detection (Z-score > 3) ─────────────────────────
    outlier_cols = ['relative_velocity_km_h', 'miss_distance_km']
    for col in outlier_cols:
        if col in df.columns and len(df) > 3:
            z_scores = np.abs((df[col] - df[col].mean()) / df[col].std())
            outlier_mask = z_scores > 3
            if outlier_mask.any():
                anomaly_report.append(
                    f"  [OUTLIER Z>3] Kolom '{col}': {outlier_mask.sum()} baris "
                    f"(max={df[col].max():.2f}, mean={df[col].mean():.2f}) — diflag, tidak dihapus."
                )
                # Flag outlier, tapi tidak dihapus (data astronomis bisa memang ekstrem)
                df[f'{col}_is_outlier'] = outlier_mask

    # ── (e) Duplikasi ────────────────────────────────────────────────
    dup_mask = df.duplicated(subset=['asteroid_id', 'close_approach_date'])
    if dup_mask.any():
        anomaly_report.append(f"  [DUPLIKASI] {dup_mask.sum()} baris duplikat ditemukan dan dihapus.")
        df = df[~dup_mask]

    # Print anomaly report ke log worker
    if anomaly_report:
        print(f"\n[ANOMALY REPORT] Periode {period_label}:")
        for msg in anomaly_report:
            print(msg)
    else:
        print(f"  [OK] Tidak ada anomali ditemukan untuk {period_label}.")

    return df


def enrich_time_granularity(df: pd.DataFrame) -> pd.DataFrame:
    """
    Menambah kolom dimensi waktu untuk kebutuhan OLAP.
    Sesuai konsep time-varying Inmon dan time granularity Vaisman:
      - year, month, quarter, day_of_week, week_of_year
    """
    df['close_approach_date'] = pd.to_datetime(df['close_approach_date'])

    df['year']         = df['close_approach_date'].dt.year
    df['month']        = df['close_approach_date'].dt.month
    df['month_name']   = df['close_approach_date'].dt.strftime('%B')
    df['quarter']      = df['close_approach_date'].dt.quarter
    df['quarter_label']= df['close_approach_date'].dt.to_period('Q').astype(str)
    df['week_of_year'] = df['close_approach_date'].dt.isocalendar().week.astype(int)
    df['day_of_week']  = df['close_approach_date'].dt.day_name()  # 'Monday', 'Tuesday', ...

    return df


def enrich_derived_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """
    Menambah kolom derived metrics untuk kedalaman analisis OLAP.
    """
    # Diameter rata-rata (avg antara min dan max)
    df['estimated_diameter_avg_km'] = (
        df['estimated_diameter_min_km'] + df['estimated_diameter_max_km']
    ) / 2

    # Hazard Score: skor komposit bahaya (0–1), kombinasi jarak dan hazard flag
    # Normalisasi miss_distance: semakin dekat = semakin berbahaya
    max_dist = df['miss_distance_km'].max() if df['miss_distance_km'].max() > 0 else 1
    proximity_score = 1 - (df['miss_distance_km'] / max_dist)  # 1 = paling dekat

    # Hazard Score = proximity * 0.6 + is_hazardous * 0.4
    df['hazard_score'] = (
        proximity_score * 0.6 +
        df['is_potentially_hazardous'].astype(float) * 0.4
    ).round(4)

    # Miss distance dalam satuan AU (Astronomical Unit) untuk referensi ilmiah
    # 1 AU ≈ 149,597,870.7 km
    df['miss_distance_au'] = (df['miss_distance_km'] / 149_597_870.7).round(8)

    return df


def check_already_loaded(engine, start_date: str, end_date: str) -> bool:
    """
    Cek apakah data periode ini sudah ada di DB.
    Mencegah insert ganda saat worker di-restart.
    """
    query = text("""
        SELECT COUNT(*) FROM fact_asteroids
        WHERE close_approach_date BETWEEN :start AND :end
    """)
    with engine.connect() as conn:
        result = conn.execute(query, {"start": start_date, "end": end_date})
        count = result.scalar()
    return count > 0


# ─────────────────────────────────────────────
# CELERY TASK UTAMA
# ─────────────────────────────────────────────
@app.task(bind=True, max_retries=3, default_retry_delay=60)
def fetch_nasa_neo_task(self, start_date: str, end_date: str):
    print(f"\n{'='*55}")
    print(f" [TASK START] ETL Periode: {start_date} → {end_date}")
    print(f"{'='*55}")

    # ── IDEMPOTENCY CHECK ────────────────────────────────────────────
    if check_already_loaded(engine, start_date, end_date):
        return f"[SKIP] Data {start_date} sudah ada di warehouse. Task dilewati."

    # ════════════════════════════════════════════════════════════════
    # FASE 1: EXTRACT
    # ════════════════════════════════════════════════════════════════
    API_KEY = "J6pyOVgIMMZRfpdEZGmMew3QeTrvqpAkeHkLWbsz"
    url = (
        f"https://api.nasa.gov/neo/rest/v1/feed"
        f"?start_date={start_date}&end_date={end_date}&api_key={API_KEY}"
    )

    try:
        response = requests.get(url, timeout=20)
        if response.status_code != 200:
            raise Exception(f"API Error {response.status_code}: {response.text[:200]}")
    except requests.exceptions.RequestException as exc:
        # Retry otomatis hingga 3x dengan delay 60 detik
        raise self.retry(exc=exc)

    # ════════════════════════════════════════════════════════════════
    # FASE 2: TRANSFORM
    # ════════════════════════════════════════════════════════════════
    data = response.json()
    raw_list = []

    for date, neos in data['near_earth_objects'].items():
        for neo in neos:
            try:
                raw_list.append({
                    'asteroid_id'               : neo['id'],
                    'name'                      : neo['name'].strip(),
                    'close_approach_date'        : date,
                    'orbiting_body'              : neo['close_approach_data'][0]['orbiting_body'],
                    'is_potentially_hazardous'   : bool(neo['is_potentially_hazardous_asteroid']),
                    'is_sentry_object'           : bool(neo['is_sentry_object']),
                    'absolute_magnitude_h'       : float(neo['absolute_magnitude_h']),
                    'estimated_diameter_min_km'  : float(neo['estimated_diameter']['kilometers']['estimated_diameter_min']),
                    'estimated_diameter_max_km'  : float(neo['estimated_diameter']['kilometers']['estimated_diameter_max']),
                    'relative_velocity_km_h'     : float(neo['close_approach_data'][0]['relative_velocity']['kilometers_per_hour']),
                    'miss_distance_km'           : float(neo['close_approach_data'][0]['miss_distance']['kilometers']),
                })
            except (KeyError, IndexError, ValueError) as parse_err:
                # Skip baris yang JSON-nya corrupt, tapi log ID-nya
                print(f"  [PARSE ERROR] Asteroid ID {neo.get('id','?')} dilewati: {parse_err}")
                continue

    if not raw_list:
        return f"[WARNING] Tidak ada data asteroid untuk {start_date}."

    df = pd.DataFrame(raw_list)

    # -- Step 2a: Anomaly Detection & Cleaning
    df = detect_and_log_anomalies(df, period_label=f"{start_date}~{end_date}")

    # -- Step 2b: Time Granularity Enrichment
    df = enrich_time_granularity(df)

    # -- Step 2c: Derived Metrics Enrichment
    df = enrich_derived_metrics(df)

    # -- Step 2d: Normalisasi tipe data akhir
    df['close_approach_date'] = df['close_approach_date'].dt.date  # simpan sebagai DATE di Postgres
    df['name'] = df['name'].str.upper()  # standarisasi nama ke uppercase

    print(f"\n  [TRANSFORM SELESAI] Shape: {df.shape} | Kolom: {list(df.columns)}")

    # ════════════════════════════════════════════════════════════════
    # FASE 3: LOAD
    # ════════════════════════════════════════════════════════════════
    df.to_sql(
        'fact_asteroids',
        engine,
        if_exists='append',
        index=False,
        method='multi',   # Bulk insert lebih cepat dari row-by-row
        chunksize=500
    )

    return (
        f"[SUKSES] {len(df)} asteroid ({start_date} s/d {end_date}) "
        f"→ {df.shape[1]} fitur tersimpan ke Data Warehouse!"
    )
