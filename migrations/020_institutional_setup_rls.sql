-- 015 created this table without row-level security, so the public key could change it.
-- Same rules as the other tables: anyone can read, only the service role can write.
ALTER TABLE institutional_setup ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS "Public read access for institutional_setup" ON institutional_setup;
CREATE POLICY "Public read access for institutional_setup"
    ON institutional_setup FOR SELECT
    USING (true);

DROP POLICY IF EXISTS "Service role write access for institutional_setup" ON institutional_setup;
CREATE POLICY "Service role write access for institutional_setup"
    ON institutional_setup FOR ALL
    USING (auth.role() = 'service_role')
    WITH CHECK (auth.role() = 'service_role');
