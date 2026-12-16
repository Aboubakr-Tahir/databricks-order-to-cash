-- Opt-in migration for a dedicated PostgreSQL 16 database. Run as its administrator.
BEGIN;
CREATE SCHEMA IF NOT EXISTS audit;

DO $$
DECLARE r text;
BEGIN
    FOREACH r IN ARRAY ARRAY['otc_app','otc_maintenance','otc_init','otc_capture','otc_audit_owner']
    LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname=r) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', r);
        END IF;
    END LOOP;
END $$;
ALTER ROLE otc_capture REPLICATION;

CREATE TABLE IF NOT EXISTS audit.business_changes (
    audit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_tx bigint NOT NULL DEFAULT pg_current_xact_id()::text::bigint,
    operation_id text NOT NULL,
    source_table text NOT NULL,
    record_id text NOT NULL,
    action text NOT NULL,
    actor text NOT NULL,
    login_name text NOT NULL DEFAULT session_user,
    reason text NOT NULL,
    context_type text NOT NULL,
    baseline_counts jsonb,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE UNIQUE INDEX IF NOT EXISTS one_baseline ON audit.business_changes(action)
    WHERE action='BASELINE';

REVOKE ALL ON SCHEMA audit FROM PUBLIC;
GRANT USAGE ON SCHEMA audit TO otc_capture, otc_audit_owner;
GRANT SELECT, INSERT ON audit.business_changes TO otc_audit_owner;
GRANT SELECT ON audit.business_changes TO otc_capture;
GRANT USAGE ON SCHEMA crm,erp,sap TO otc_app,otc_maintenance,otc_capture;
GRANT SELECT ON ALL TABLES IN SCHEMA crm,erp,sap TO otc_capture;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA crm,erp,sap
    TO otc_app,otc_maintenance;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM audit.business_changes WHERE action='BASELINE') THEN
        GRANT USAGE ON SCHEMA crm,erp,sap TO otc_init;
        GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA crm,erp,sap TO otc_init;
    END IF;
END $$;

CREATE OR REPLACE FUNCTION audit.record_change() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    actor_name text := nullif(btrim(current_setting('otc.actor',true)), '');
    why text := nullif(btrim(current_setting('otc.reason',true)), '');
    op text := nullif(btrim(current_setting('otc.operation_id',true)), '');
    kind text := coalesce(nullif(current_setting('otc.context',true),''),'normal');
    row_id text := coalesce(to_jsonb(NEW)->>TG_ARGV[0],to_jsonb(OLD)->>TG_ARGV[0]);
BEGIN
    IF TG_OP='UPDATE' AND row_id IS DISTINCT FROM (to_jsonb(OLD)->>TG_ARGV[0]) THEN
        RAISE EXCEPTION 'Financial primary keys are immutable' USING ERRCODE='23514';
    END IF;
    IF session_user='otc_init' AND TG_OP='INSERT' AND
       NOT EXISTS (SELECT FROM audit.business_changes WHERE action='BASELINE') THEN
        RETURN NULL;
    END IF;
    IF actor_name IS NULL OR why IS NULL OR op IS NULL OR
       kind <> (CASE WHEN session_user='otc_maintenance' THEN 'maintenance' ELSE 'normal' END) THEN
        RAISE EXCEPTION 'Invalid transaction audit context' USING ERRCODE='23514';
    END IF;
    INSERT INTO audit.business_changes
        (operation_id,source_table,record_id,action,actor,reason,context_type)
    VALUES (op,TG_TABLE_SCHEMA||'.'||TG_TABLE_NAME,row_id,TG_OP,actor_name,why,kind);
    RETURN NULL;
END $$;
ALTER FUNCTION audit.record_change() OWNER TO otc_audit_owner;
REVOKE ALL ON FUNCTION audit.record_change() FROM PUBLIC;

DO $$
DECLARE t text; k text;
BEGIN
    FOR t,k IN SELECT * FROM (VALUES ('invoices','invoice_id'),('invoice_lines','invoice_line_id'),
        ('payments','payment_id'),('payment_allocations','allocation_id')) AS keys(tbl,pk)
    LOOP
        EXECUTE format('ALTER TABLE sap.%I REPLICA IDENTITY FULL',t);
        EXECUTE format('CREATE OR REPLACE TRIGGER otc_finance_audit
            AFTER INSERT OR UPDATE OR DELETE ON sap.%I FOR EACH ROW
            EXECUTE FUNCTION audit.record_change(%L)',t,k);
    END LOOP;
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname='otc_cdc') THEN
        CREATE PUBLICATION otc_cdc WITH (publish='insert,update,delete');
    END IF;
END $$;
ALTER PUBLICATION otc_cdc SET TABLE crm.accounts,crm.opportunities,
    erp.customers,erp.products,erp.sales_orders,erp.sales_order_lines,
    erp.deliveries,erp.delivery_lines,sap.customers,sap.invoices,sap.invoice_lines,
    sap.payments,sap.payment_allocations,audit.business_changes;
COMMIT;
