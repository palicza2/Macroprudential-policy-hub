-- A CCyB rate can be revised before it starts, so one start date may have several decisions.
-- The old key (country, start date) had room for only one of them. Now each decision has its own row.
-- NULLS NOT DISTINCT: a row without a decision date is updated by the next build, not added again.
-- The pipeline works before and after this migration; the next write after it adds the missing decisions.
ALTER TABLE ccyb_decisions DROP CONSTRAINT IF EXISTS ccyb_decisions_country_iso2_effective_date_key;
ALTER TABLE ccyb_decisions DROP CONSTRAINT IF EXISTS ccyb_decisions_country_start_decision_key;
ALTER TABLE ccyb_decisions ADD CONSTRAINT ccyb_decisions_country_start_decision_key
    UNIQUE NULLS NOT DISTINCT (country_iso2, effective_date, decision_date);

-- The trend counts rates per start date, so it must read only the latest decision of each country.
-- Same definition as 010 on top of that. mv_latest_ccyb_snapshot already takes the latest decision.
DROP MATERIALIZED VIEW IF EXISTS mv_ccyb_diffusion_trend;

CREATE MATERIALIZED VIEW mv_ccyb_diffusion_trend AS
WITH latest_decision AS (
    SELECT DISTINCT ON (country_iso2, effective_date) country_iso2, effective_date, rate
    FROM ccyb_decisions
    WHERE rate IS NOT NULL
    ORDER BY country_iso2, effective_date, COALESCE(decision_date, effective_date) DESC, id DESC
)
SELECT
    effective_date AS date,
    COUNT(DISTINCT country_iso2) FILTER (WHERE rate > 0) AS countries_with_buffer,
    ROUND(AVG(rate) FILTER (WHERE rate > 0), 2) AS avg_rate,
    ROUND(MAX(rate), 2) AS max_rate,
    ROUND(MIN(rate) FILTER (WHERE rate > 0), 2) AS min_rate,
    NOW() AS updated_at
FROM latest_decision
GROUP BY effective_date
ORDER BY effective_date;

CREATE UNIQUE INDEX idx_mv_ccyb_trend_date ON mv_ccyb_diffusion_trend(date);
GRANT SELECT ON mv_ccyb_diffusion_trend TO anon, authenticated, service_role;
