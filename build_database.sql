-- ============================================================
-- build_database.sql  — DDL Data Warehouse: NASA Near-Earth Objects
-- Perbaikan:
--   1. Tabel fact dengan partisi per tahun
--   2. PostgreSQL Extensions (pg_trgm, btree_gin)
--   3. Multiple Indexes (B-tree, GIN) untuk performa OLAP
--   4. Materialized View untuk agregasi OLAP siap pakai
--   5. Views dimensi waktu untuk OLAP drill-down
-- ============================================================

-- ─────────────────────────────────────────────────────────────
-- 0. EXTENSIONS (Peningkatan Performa OLAP)
-- ─────────────────────────────────────────────────────────────
-- pg_trgm: Full-text similarity search pada nama asteroid
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- btree_gin: Mendukung GIN index pada tipe data biasa (boolean, numeric)
CREATE EXTENSION IF NOT EXISTS btree_gin;

-- pg_stat_statements: Monitoring performa query (benchmark)
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;


-- ─────────────────────────────────────────────────────────────
-- 1. FACT TABLE UTAMA (dengan PARTISI per tahun)
-- ─────────────────────────────────────────────────────────────
DROP TABLE IF EXISTS fact_asteroids CASCADE;

CREATE TABLE fact_asteroids (
    -- Dimensi Identitas
    asteroid_id                 VARCHAR(50)     NOT NULL,
    name                        VARCHAR(100)    NOT NULL,

    -- Dimensi Waktu (raw + granularitas)
    close_approach_date         DATE            NOT NULL,
    year                        SMALLINT,
    month                       SMALLINT,
    month_name                  VARCHAR(15),
    quarter                     SMALLINT,
    quarter_label               VARCHAR(10),     -- e.g. '2024Q1'
    week_of_year                SMALLINT,
    day_of_week                 VARCHAR(15),

    -- Dimensi Kategori
    orbiting_body               VARCHAR(50),
    is_potentially_hazardous    BOOLEAN         DEFAULT FALSE,
    is_sentry_object            BOOLEAN         DEFAULT FALSE,

    -- Measures / Metrik Fisik
    absolute_magnitude_h        NUMERIC(8,4),
    estimated_diameter_min_km   NUMERIC(12,6),
    estimated_diameter_max_km   NUMERIC(12,6),
    estimated_diameter_avg_km   NUMERIC(12,6),  -- DERIVED: (min+max)/2
    relative_velocity_km_h      NUMERIC(14,4),
    miss_distance_km             NUMERIC(18,4),
    miss_distance_au             NUMERIC(14,8),  -- DERIVED: km / 149597870.7

    -- Derived / Composite Metrics
    hazard_score                NUMERIC(5,4),   -- Komposit skor 0-1
    relative_velocity_km_h_is_outlier  BOOLEAN DEFAULT FALSE,
    miss_distance_km_is_outlier        BOOLEAN DEFAULT FALSE,

    -- Metadata
    loaded_at                   TIMESTAMPTZ     DEFAULT NOW()

) PARTITION BY RANGE (close_approach_date);


-- ─────────────────────────────────────────────────────────────
-- 2. TABEL PARTISI PER TAHUN
-- ─────────────────────────────────────────────────────────────
CREATE TABLE fact_asteroids_2024
    PARTITION OF fact_asteroids
    FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');

CREATE TABLE fact_asteroids_2025
    PARTITION OF fact_asteroids
    FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');


-- ─────────────────────────────────────────────────────────────
-- 3. INDEXES UNTUK PERFORMA OLAP
-- ─────────────────────────────────────────────────────────────

-- B-tree Index: Filter & sort berdasarkan tanggal (paling sering dipakai)
CREATE INDEX idx_ast_date       ON fact_asteroids(close_approach_date);

-- B-tree Index: Filter per tahun/bulan/kuartal (time granularity OLAP)
CREATE INDEX idx_ast_year       ON fact_asteroids(year);
CREATE INDEX idx_ast_month      ON fact_asteroids(year, month);
CREATE INDEX idx_ast_quarter    ON fact_asteroids(year, quarter);

-- B-tree Index: Filter asteroid berbahaya (frequent OLAP filter)
CREATE INDEX idx_ast_hazardous  ON fact_asteroids(is_potentially_hazardous);

-- B-tree Index: Sort/filter berdasarkan hazard_score (dashboard ranking)
CREATE INDEX idx_ast_hazard_score ON fact_asteroids(hazard_score DESC);

-- GIN Index (btree_gin): Multi-column filter campuran tipe data
-- Memungkinkan query: WHERE is_potentially_hazardous = true AND year = 2024
CREATE INDEX idx_ast_gin_hazard_year
    ON fact_asteroids USING GIN (is_potentially_hazardous, year);

-- GIN Index (pg_trgm): Full-text search nama asteroid
-- Memungkinkan: WHERE name ILIKE '%Apollo%'
CREATE INDEX idx_ast_name_trgm
    ON fact_asteroids USING GIN (name gin_trgm_ops);

-- B-tree Index: Analisis miss distance (sorting nearest approaches)
CREATE INDEX idx_ast_miss_dist  ON fact_asteroids(miss_distance_km ASC);


-- ─────────────────────────────────────────────────────────────
-- 4. MATERIALIZED VIEWS UNTUK OLAP
-- Materialized View = hasil query di-"cache" ke disk,
-- sehingga agregasi berat tidak perlu dihitung ulang setiap query.
-- ─────────────────────────────────────────────────────────────

-- ── MV 1: Agregasi Bulanan ──────────────────────────────────
-- "Berapa banyak asteroid per bulan? Rata-rata kecepatan dan jarak?"
CREATE MATERIALIZED VIEW mv_monthly_summary AS
SELECT
    year,
    month,
    month_name,
    quarter,
    quarter_label,
    COUNT(*)                                    AS total_asteroids,
    SUM(is_potentially_hazardous::INT)          AS total_hazardous,
    ROUND(AVG(relative_velocity_km_h)::NUMERIC, 2)  AS avg_velocity_km_h,
    ROUND(MIN(miss_distance_km)::NUMERIC, 2)        AS min_miss_dist_km,
    ROUND(AVG(miss_distance_km)::NUMERIC, 2)        AS avg_miss_dist_km,
    ROUND(AVG(estimated_diameter_avg_km)::NUMERIC, 6) AS avg_diameter_km,
    ROUND(AVG(hazard_score)::NUMERIC, 4)            AS avg_hazard_score
FROM fact_asteroids
GROUP BY year, month, month_name, quarter, quarter_label
ORDER BY year, month
WITH DATA;

CREATE UNIQUE INDEX idx_mv_monthly ON mv_monthly_summary(year, month);


-- ── MV 2: Top 20 Asteroid Paling Berbahaya ──────────────────
-- "Asteroid mana yang paling dekat & paling cepat melintas?"
CREATE MATERIALIZED VIEW mv_top_dangerous AS
SELECT
    asteroid_id,
    name,
    close_approach_date,
    year,
    month,
    miss_distance_km,
    miss_distance_au,
    relative_velocity_km_h,
    estimated_diameter_avg_km,
    hazard_score,
    is_potentially_hazardous
FROM fact_asteroids
ORDER BY hazard_score DESC, miss_distance_km ASC
LIMIT 100
WITH DATA;

CREATE UNIQUE INDEX idx_mv_dangerous ON mv_top_dangerous(asteroid_id, close_approach_date);


-- ── MV 3: Statistik per Kuartal ─────────────────────────────
-- "Tren per kuartal: apakah ada seasonal pattern?"
CREATE MATERIALIZED VIEW mv_quarterly_stats AS
SELECT
    year,
    quarter,
    quarter_label,
    COUNT(*)                                    AS total_asteroids,
    SUM(is_potentially_hazardous::INT)          AS total_hazardous,
    ROUND(AVG(relative_velocity_km_h)::NUMERIC, 2)  AS avg_velocity_km_h,
    ROUND(AVG(miss_distance_km)::NUMERIC, 2)        AS avg_miss_dist_km,
    ROUND(MAX(hazard_score)::NUMERIC, 4)            AS max_hazard_score,
    ROUND(AVG(hazard_score)::NUMERIC, 4)            AS avg_hazard_score
FROM fact_asteroids
GROUP BY year, quarter, quarter_label
ORDER BY year, quarter
WITH DATA;

CREATE UNIQUE INDEX idx_mv_quarterly ON mv_quarterly_stats(year, quarter);


-- ── MV 4: Profil per Hari-dalam-Seminggu ────────────────────
-- "Apakah ada pola hari tertentu yang lebih banyak close approach?"
CREATE MATERIALIZED VIEW mv_dayofweek_pattern AS
SELECT
    day_of_week,
    COUNT(*)                                AS total_asteroids,
    SUM(is_potentially_hazardous::INT)      AS total_hazardous,
    ROUND(AVG(miss_distance_km)::NUMERIC, 2) AS avg_miss_dist_km
FROM fact_asteroids
GROUP BY day_of_week
ORDER BY total_asteroids DESC
WITH DATA;


-- ─────────────────────────────────────────────────────────────
-- 5. REFRESH FUNCTION (untuk dipanggil setelah ETL selesai)
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION refresh_all_materialized_views()
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY mv_monthly_summary;
    REFRESH MATERIALIZED VIEW CONCURRENTLY mv_top_dangerous;
    REFRESH MATERIALIZED VIEW CONCURRENTLY mv_quarterly_stats;
    REFRESH MATERIALIZED VIEW CONCURRENTLY mv_dayofweek_pattern;
    RAISE NOTICE 'Semua Materialized View berhasil di-refresh: %', NOW();
END;
$$;

-- Panggil fungsi refresh setelah DDL selesai
SELECT refresh_all_materialized_views();


-- ─────────────────────────────────────────────────────────────
-- 6. PERFORMANCE BENCHMARK QUERY (untuk laporan)
-- Jalankan SEBELUM dan SESUDAH index untuk bandingkan
-- ─────────────────────────────────────────────────────────────
/*
-- Aktifkan timing di psql: \timing on

-- Test 1: Query tanpa index (jalankan sebelum CREATE INDEX)
EXPLAIN ANALYZE
SELECT year, quarter, COUNT(*), AVG(miss_distance_km)
FROM fact_asteroids
WHERE is_potentially_hazardous = TRUE
GROUP BY year, quarter;

-- Test 2: Full-text search nama asteroid (uji pg_trgm index)
EXPLAIN ANALYZE
SELECT name, close_approach_date, miss_distance_km
FROM fact_asteroids
WHERE name ILIKE '%Apollo%';

-- Test 3: Query via Materialized View (bandingkan vs query langsung)
EXPLAIN ANALYZE
SELECT * FROM mv_monthly_summary WHERE year = 2024;

-- Test 4: Nearest approach (uji idx_ast_miss_dist)
EXPLAIN ANALYZE
SELECT name, close_approach_date, miss_distance_km, hazard_score
FROM fact_asteroids
ORDER BY miss_distance_km ASC
LIMIT 10;
*/
