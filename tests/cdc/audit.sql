-- Only run on a disposable database as its administrator.
BEGIN;
DO $$
BEGIN
    ASSERT (SELECT count(*) FROM pg_publication_tables WHERE pubname='otc_cdc') = 14,
        'Expected the 14 published tables';
END $$;

INSERT INTO sap.customers(customer_id, legal_name) VALUES ('audit-c','Audit fixture');
SET SESSION AUTHORIZATION otc_app;
SET LOCAL otc.context = 'initialization';
DO $$
BEGIN
    BEGIN
        INSERT INTO sap.invoices(invoice_id,customer_id,erp_order_id,invoice_date,due_date,total_amount)
        VALUES ('audit-i','audit-c','o',current_date,current_date,100);
        RAISE EXCEPTION 'missing context accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
END $$;

SET LOCAL otc.context = 'normal';
SET LOCAL otc.actor = 'finance';
SET LOCAL otc.reason = 'correction';
SET LOCAL otc.operation_id = 'test-1';
INSERT INTO sap.invoices(invoice_id,customer_id,erp_order_id,invoice_date,due_date,total_amount)
VALUES ('audit-i','audit-c','o',current_date,current_date,100);
UPDATE sap.invoices SET total_amount=101 WHERE invoice_id='audit-i';
UPDATE sap.invoices SET total_amount=102 WHERE invoice_id='audit-i';
SAVEPOINT before_cancel;
UPDATE sap.invoices SET status='CANCELLED' WHERE invoice_id='audit-i';
ROLLBACK TO before_cancel;
DELETE FROM sap.invoices WHERE invoice_id='audit-i';
DO $$
BEGIN
    BEGIN
        DELETE FROM audit.business_changes;
        RAISE EXCEPTION 'application can delete audit history';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
END $$;
RESET SESSION AUTHORIZATION;
DO $$
BEGIN
    ASSERT (SELECT array_agg(action ORDER BY audit_id) FROM audit.business_changes
        WHERE record_id='audit-i' AND actor='finance' AND login_name='otc_app'
          AND operation_id='test-1' AND reason='correction' AND context_type='normal')
        = ARRAY['INSERT','UPDATE','UPDATE','DELETE'];
END $$;
ROLLBACK;
