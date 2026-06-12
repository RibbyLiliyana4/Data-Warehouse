"""
dashboard.py — Atoti DataMart + OLAP Cube
Kompatibel dengan Atoti 0.9.x (non-Jupyter / script mode)
"""

import pandas as pd
from sqlalchemy import create_engine
import atoti as tt

DB_URL = 'postgresql+psycopg2://postgres:ribbyuki@localhost:5432/uas_dw2'
engine = create_engine(DB_URL)

print("=" * 60)
print(" MEMBANGUN DATAMART & ATOTI HYPERCUBE")
print("=" * 60)

print("\n[1/4] Mengambil data dari Data Warehouse...")

df_fact = pd.read_sql("""
    SELECT
        asteroid_id,
        name,
        close_approach_date,
        COALESCE(year, 0)::integer           AS year,
        COALESCE(month, 0)::integer          AS month,
        COALESCE(month_name, 'Unknown')      AS month_name,
        COALESCE(quarter, 0)::integer        AS quarter,
        COALESCE(quarter_label, 'Unknown')   AS quarter_label,
        COALESCE(week_of_year, 0)::integer   AS week_of_year,
        COALESCE(day_of_week, 'Unknown')     AS day_of_week,
        COALESCE(orbiting_body, 'Unknown')   AS orbiting_body,
        COALESCE(is_potentially_hazardous, FALSE)  AS is_potentially_hazardous,
        COALESCE(is_sentry_object, FALSE)          AS is_sentry_object,
        COALESCE(absolute_magnitude_h, 0.0)        AS absolute_magnitude_h,
        COALESCE(estimated_diameter_avg_km, 0.0)   AS estimated_diameter_avg_km,
        COALESCE(relative_velocity_km_h, 0.0)      AS relative_velocity_km_h,
        COALESCE(miss_distance_km, 0.0)            AS miss_distance_km,
        COALESCE(miss_distance_au, 0.0)            AS miss_distance_au,
        COALESCE(hazard_score, 0.0)                AS hazard_score
    FROM fact_asteroids
    ORDER BY close_approach_date
""", engine)

df_monthly   = pd.read_sql("SELECT * FROM mv_monthly_summary ORDER BY year, month", engine)
df_dangerous = pd.read_sql("SELECT * FROM mv_top_dangerous", engine)

print(f"   ✓ Fact Table   : {len(df_fact):,} baris, {df_fact.shape[1]} kolom")
print(f"   ✓ Monthly MV   : {len(df_monthly)} baris")
print(f"   ✓ Dangerous MV : {len(df_dangerous)} baris")

print("\n[2/4] Normalisasi tipe data untuk Atoti...")

df_fact['close_approach_date']      = pd.to_datetime(df_fact['close_approach_date'])
df_fact['is_potentially_hazardous'] = df_fact['is_potentially_hazardous'].astype(bool)
df_fact['is_sentry_object']         = df_fact['is_sentry_object'].astype(bool)
df_fact['year']                     = df_fact['year'].astype('int64')
df_fact['month']                    = df_fact['month'].astype('int64')
df_fact['quarter']                  = df_fact['quarter'].astype('int64')
df_fact['week_of_year']             = df_fact['week_of_year'].astype('int64')
df_fact['month_name']               = df_fact['month_name'].fillna('Unknown').astype(str)
df_fact['quarter_label']            = df_fact['quarter_label'].fillna('Unknown').astype(str)
df_fact['day_of_week']              = df_fact['day_of_week'].fillna('Unknown').astype(str)
df_fact['orbiting_body']            = df_fact['orbiting_body'].fillna('Unknown').astype(str)
df_fact['name']                     = df_fact['name'].fillna('UNKNOWN').astype(str)

# Kolom derived
df_fact['year_str']      = df_fact['year'].astype(str)
df_fact['quarter_str']   = df_fact['quarter_label'].astype(str)
df_fact['month_label']   = df_fact['month_name'] + ' ' + df_fact['year_str']
df_fact['week_str']      = 'W' + df_fact['week_of_year'].astype(str).str.zfill(2)
df_fact['hazard_flag']   = df_fact['is_potentially_hazardous'].map(
                               {True: 'BERBAHAYA', False: 'AMAN'}
                           )
# Integer version of boolean untuk measure sum
df_fact['hazardous_int'] = df_fact['is_potentially_hazardous'].astype('int64')

print(f"   ✓ Shape setelah normalisasi: {df_fact.shape}")
print(f"   ✓ Null tersisa: {df_fact.isnull().sum().sum()} total")

print("\n[3/4] Membangun Atoti Session & DataMart...")

session = tt.Session.start()

asteroids_tbl = session.read_pandas(
    df_fact,
    table_name="Fact_Asteroids",
    keys=["asteroid_id", "close_approach_date"]
)

monthly_tbl = session.read_pandas(
    df_monthly,
    table_name="Monthly_Summary",
    keys=["year", "month"]
)

dangerous_tbl = session.read_pandas(
    df_dangerous,
    table_name="Top_Dangerous",
    keys=["asteroid_id", "close_approach_date"]
)

print("\n[4/4] Membuat Hypercube dengan Hierarki OLAP...")

cube = session.create_cube(asteroids_tbl, "AsteroidsCube")
h    = cube.hierarchies
m    = cube.measures

# Hierarki Waktu: Year → Quarter → Month → Date
h["Time"] = {
    "Year"    : asteroids_tbl["year_str"],
    "Quarter" : asteroids_tbl["quarter_str"],
    "Month"   : asteroids_tbl["month_label"],
    "Date"    : asteroids_tbl["close_approach_date"],
}

# Hierarki Status Bahaya
h["Hazard Status"] = {
    "Hazard Flag"   : asteroids_tbl["hazard_flag"],
    "Sentry Object" : asteroids_tbl["is_sentry_object"],
    "Asteroid Name" : asteroids_tbl["name"],
}

# Hierarki Orbit
h["Orbit"] = {
    "Orbiting Body" : asteroids_tbl["orbiting_body"],
    "Asteroid Name" : asteroids_tbl["name"],
}

# Hierarki Pola Hari
h["Day Pattern"] = {
    "Day of Week"  : asteroids_tbl["day_of_week"],
    "Week of Year" : asteroids_tbl["week_str"],
}

# Measures
m["Total Asteroids"]        = tt.agg.count_distinct(asteroids_tbl["asteroid_id"])
m["Total Hazardous"]        = tt.agg.sum(asteroids_tbl["hazardous_int"])
m["Hazard Rate (%)"]        = m["Total Hazardous"] * 100.0 / m["Total Asteroids"]
m["Avg Miss Distance (km)"] = tt.agg.mean(asteroids_tbl["miss_distance_km"])
m["Min Miss Distance (km)"] = tt.agg.min(asteroids_tbl["miss_distance_km"])
m["Min Miss Distance (AU)"] = tt.agg.min(asteroids_tbl["miss_distance_au"])
m["Avg Velocity (km/h)"]    = tt.agg.mean(asteroids_tbl["relative_velocity_km_h"])
m["Max Velocity (km/h)"]    = tt.agg.max(asteroids_tbl["relative_velocity_km_h"])
m["Avg Diameter (km)"]      = tt.agg.mean(asteroids_tbl["estimated_diameter_avg_km"])
m["Avg Hazard Score"]       = tt.agg.mean(asteroids_tbl["hazard_score"])
m["Max Hazard Score"]       = tt.agg.max(asteroids_tbl["hazard_score"])

print("   ✓ Hierarki : Time, Hazard Status, Orbit, Day Pattern")
print("   ✓ Measures : 11 measures siap")

print("\n" + "=" * 60)
print(f" ✅ DATAMART AKTIF! Buka: {session.link}")
print("=" * 60)
print("""
PANDUAN BUAT WIDGET DI BROWSER UI:
Buka link di atas, lalu buat 7 widget berikut:

[1] LINE CHART — Tren Bulanan
    Rows    : Time > Month
    Values  : Total Asteroids, Total Hazardous

[2] BAR CHART — Distribusi per Kuartal
    Rows    : Time > Quarter
    Values  : Total Asteroids, Hazard Rate (%)

[3] SCATTER — Miss Distance vs Velocity
    Rows    : Hazard Status > Hazard Flag
    Values  : Avg Miss Distance (km), Avg Velocity (km/h)

[4] PIVOT TABLE — Year x Quarter x Hazard
    Rows    : Time > Year, Time > Quarter
    Columns : Hazard Status > Hazard Flag
    Values  : Total Asteroids, Avg Miss Distance (km), Avg Hazard Score

[5] BAR CHART — Pola Hari dalam Seminggu
    Rows    : Day Pattern > Day of Week
    Values  : Total Asteroids

[6] TABLE — Ranking Hazard Score
    Rows    : Hazard Status > Asteroid Name
    Values  : Min Miss Distance (km), Max Velocity (km/h), Max Hazard Score

[7] PIE / BAR — Distribusi Orbiting Body
    Rows    : Orbit > Orbiting Body
    Values  : Total Asteroids
""")

session.wait()