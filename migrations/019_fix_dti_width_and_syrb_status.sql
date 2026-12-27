-- 1. DTI/LTI allowances are free text, e.g. "15% (on total new lending volume)".
ALTER TABLE dti_lti_rules ALTER COLUMN allowance_share TYPE TEXT;

-- 2. "Not active" contains "active", so the 013 view counted ended SyRB measures.
--    Same definition as 013 plus the '%not active%' exclusion.
DROP MATERIALIZED VIEW IF EXISTS mv_latest_syrb_snapshot;

CREATE MATERIALIZED VIEW mv_latest_syrb_snapshot AS
WITH active_syrb AS (
    SELECT country_iso2, measure_type, sector, rate, effective_date
    FROM syrb_measures
    WHERE (status ILIKE '%active%' OR status ILIKE '%applicable%')
      AND status NOT ILIKE '%not active%'
      AND status NOT ILIKE '%inactive%'
      AND status NOT ILIKE '%not applicable%'
      AND status NOT ILIKE '%revoked%'
      AND status NOT ILIKE '%deactivated%'
      AND status NOT ILIKE '%expired%'
      AND status NOT ILIKE '%no longer%'
      AND rate > 0
      AND rate <= 10.0
),
latest_general AS (
    SELECT DISTINCT ON (country_iso2) country_iso2, rate AS general_rate
    FROM active_syrb
    WHERE measure_type = 'General'
    ORDER BY country_iso2, effective_date DESC NULLS LAST
),
latest_sectoral_per_sector AS (
    SELECT DISTINCT ON (country_iso2, sector) country_iso2, sector, rate
    FROM active_syrb
    WHERE measure_type = 'Sectoral'
    ORDER BY country_iso2, sector, effective_date DESC NULLS LAST
),
latest_sectoral AS (
    SELECT country_iso2, COALESCE(SUM(rate), 0) AS sectoral_rate
    FROM latest_sectoral_per_sector
    GROUP BY country_iso2
)
SELECT
    COALESCE(g.country_iso2, s.country_iso2) AS country_iso2,
    COALESCE(g.general_rate, 0) AS general_rate,
    COALESCE(s.sectoral_rate, 0) AS sectoral_rate,
    COALESCE(g.general_rate, 0) + COALESCE(s.sectoral_rate, 0) AS total_rate,
    NOW() AS updated_at
FROM latest_general g
FULL OUTER JOIN latest_sectoral s ON g.country_iso2 = s.country_iso2;

CREATE UNIQUE INDEX idx_mv_latest_syrb_country ON mv_latest_syrb_snapshot(country_iso2);
GRANT SELECT ON mv_latest_syrb_snapshot TO anon, authenticated, service_role;
