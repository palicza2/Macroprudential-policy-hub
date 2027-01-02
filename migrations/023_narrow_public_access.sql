-- The data is public and stays readable. This only removes access that nobody uses.
--
-- 1. The "Service role write access" rules do nothing: the service role is not subject to row level security.
--    They only make the database check two read rules for every public read.
-- 2. The two trigger functions could be called through the public API. Triggers run them without this right.
-- 3. The public roles had rights to change tables. Row level security refused it already; now the rights are gone too.
-- 4. Only mv_latest_osii_snapshot is read by the site. The other views stay for the service role.
-- 5. Nothing uses the GraphQL API. To bring it back: CREATE EXTENSION pg_graphql;
--
-- Running this file twice changes nothing.
DO $$
DECLARE
    item RECORD;
BEGIN
    FOR item IN
        SELECT tablename, policyname FROM pg_policies
        WHERE schemaname = 'public' AND cmd = 'ALL' AND policyname LIKE 'Service role write access for %'
    LOOP
        EXECUTE format('DROP POLICY %I ON public.%I', item.policyname, item.tablename);
    END LOOP;

    FOR item IN
        SELECT matviewname FROM pg_matviews
        WHERE schemaname = 'public' AND matviewname <> 'mv_latest_osii_snapshot'
    LOOP
        EXECUTE format('REVOKE SELECT ON public.%I FROM anon, authenticated', item.matviewname);
    END LOOP;
END $$;

REVOKE EXECUTE ON FUNCTION public.refresh_materialized_views() FROM PUBLIC, anon, authenticated;
REVOKE EXECUTE ON FUNCTION public.update_updated_at_column() FROM PUBLIC, anon, authenticated;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON ALL TABLES IN SCHEMA public FROM anon, authenticated;

DROP EXTENSION IF EXISTS pg_graphql;
