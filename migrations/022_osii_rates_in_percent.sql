-- O-SII and G-SII rates in percent (1.75), like the CCyB and SyRB rates. Until now they were fractions (0.0175).
--
-- Order: 1. this migration, 2. merge the code, 3. rebuild. No build may run between 1 and 2: the old
-- code would write fractions again. The old site shows percent values correctly, the new site needs them.
--
-- rate is DECIMAL(5,2), so the fractions were already rounded to whole percents (1.75% was stored as
-- 0.02). This migration cannot bring the lost digits back; the rebuild in step 3 writes the exact rates.
--
-- The column comment records the unit, so running this file twice changes nothing.
-- If a new build has already written percent values, the CHECK (rate <= 5) stops the migration.
DO $$
BEGIN
    IF col_description('osii_banks'::regclass, (
        SELECT attnum FROM pg_attribute WHERE attrelid = 'osii_banks'::regclass AND attname = 'rate'
    )) IS DISTINCT FROM 'Percent: 1.75 means 1.75%' THEN
        UPDATE osii_banks SET rate = rate * 100;  -- the trigger refreshes mv_latest_osii_snapshot
        COMMENT ON COLUMN osii_banks.rate IS 'Percent: 1.75 means 1.75%';
    END IF;
END $$;
