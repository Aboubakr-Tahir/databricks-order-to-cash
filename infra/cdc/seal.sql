-- Run as administrator with source writers stopped, after any historical load.
BEGIN;
DO $$
DECLARE t record; n bigint; counts jsonb := '{}';
BEGIN
    FOR t IN SELECT schemaname,tablename FROM pg_publication_tables
        WHERE pubname='otc_cdc' AND schemaname <> 'audit' ORDER BY 1,2
    LOOP
        EXECUTE format('LOCK TABLE %I.%I IN SHARE MODE',t.schemaname,t.tablename);
        EXECUTE format('SELECT count(*) FROM %I.%I',t.schemaname,t.tablename) INTO n;
        counts := counts || jsonb_build_object(t.schemaname||'.'||t.tablename,n);
    END LOOP;
    IF (SELECT count(*) FROM jsonb_object_keys(counts)) <> 13 THEN
        RAISE EXCEPTION 'Incomplete source publication';
    END IF;
    INSERT INTO audit.business_changes
        (operation_id,source_table,record_id,action,actor,reason,context_type,baseline_counts)
    VALUES ('baseline','*','*','BASELINE',session_user,'Register historical baseline',
            'initialization',counts) ON CONFLICT DO NOTHING;
END $$;
REVOKE INSERT, SELECT ON ALL TABLES IN SCHEMA crm,erp,sap FROM otc_init;
ALTER ROLE otc_init NOLOGIN;
COMMIT;
