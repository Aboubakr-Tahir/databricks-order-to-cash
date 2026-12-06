
BEGIN;

-- CRM indexes
CREATE INDEX IF NOT EXISTS idx_crm_accounts_tax_id
    ON crm.accounts(tax_id);

CREATE INDEX IF NOT EXISTS idx_crm_opportunities_account
    ON crm.opportunities(account_id);

-- ERP indexes
CREATE INDEX IF NOT EXISTS idx_erp_customers_crm_account
    ON erp.customers(crm_account_id);

CREATE INDEX IF NOT EXISTS idx_erp_customers_tax_id
    ON erp.customers(tax_id);

CREATE INDEX IF NOT EXISTS idx_erp_orders_customer
    ON erp.sales_orders(customer_id);

CREATE INDEX IF NOT EXISTS idx_erp_orders_crm_opportunity
    ON erp.sales_orders(crm_opportunity_id);

CREATE INDEX IF NOT EXISTS idx_erp_order_lines_order
    ON erp.sales_order_lines(order_id);

CREATE INDEX IF NOT EXISTS idx_erp_order_lines_product
    ON erp.sales_order_lines(product_id);

CREATE INDEX IF NOT EXISTS idx_erp_deliveries_order
    ON erp.deliveries(order_id);

CREATE INDEX IF NOT EXISTS idx_erp_delivery_lines_delivery
    ON erp.delivery_lines(delivery_id);

CREATE INDEX IF NOT EXISTS idx_erp_delivery_lines_order_line
    ON erp.delivery_lines(order_line_id);

-- SAP indexes
CREATE INDEX IF NOT EXISTS idx_sap_customers_erp_customer
    ON sap.customers(erp_customer_id);

CREATE INDEX IF NOT EXISTS idx_sap_customers_tax_id
    ON sap.customers(tax_id);

CREATE INDEX IF NOT EXISTS idx_sap_invoices_customer
    ON sap.invoices(customer_id);

CREATE INDEX IF NOT EXISTS idx_sap_invoices_erp_order
    ON sap.invoices(erp_order_id);

CREATE INDEX IF NOT EXISTS idx_sap_invoice_lines_invoice
    ON sap.invoice_lines(invoice_id);

CREATE INDEX IF NOT EXISTS idx_sap_invoice_lines_erp_order_line
    ON sap.invoice_lines(erp_order_line_id);

CREATE INDEX IF NOT EXISTS idx_sap_invoice_lines_erp_delivery_line
    ON sap.invoice_lines(erp_delivery_line_id);

CREATE INDEX IF NOT EXISTS idx_sap_payments_customer
    ON sap.payments(customer_id);

CREATE INDEX IF NOT EXISTS idx_sap_allocations_payment
    ON sap.payment_allocations(payment_id);

CREATE INDEX IF NOT EXISTS idx_sap_allocations_invoice
    ON sap.payment_allocations(invoice_id);

-- Business date indexes
CREATE INDEX IF NOT EXISTS idx_erp_orders_date
    ON erp.sales_orders(order_date);

CREATE INDEX IF NOT EXISTS idx_sap_invoices_date
    ON sap.invoices(invoice_date);

CREATE INDEX IF NOT EXISTS idx_sap_invoices_due_date
    ON sap.invoices(due_date);

CREATE INDEX IF NOT EXISTS idx_sap_payments_date
    ON sap.payments(payment_date);

-- Incremental ingestion indexes
CREATE INDEX IF NOT EXISTS idx_crm_accounts_watermark
    ON crm.accounts(updated_at, account_id);

CREATE INDEX IF NOT EXISTS idx_crm_opportunities_watermark
    ON crm.opportunities(updated_at, opportunity_id);

CREATE INDEX IF NOT EXISTS idx_erp_customers_watermark
    ON erp.customers(updated_at, customer_id);

CREATE INDEX IF NOT EXISTS idx_erp_products_watermark
    ON erp.products(updated_at, product_id);

CREATE INDEX IF NOT EXISTS idx_erp_orders_watermark
    ON erp.sales_orders(updated_at, order_id);

CREATE INDEX IF NOT EXISTS idx_erp_order_lines_watermark
    ON erp.sales_order_lines(updated_at, order_line_id);

CREATE INDEX IF NOT EXISTS idx_erp_deliveries_watermark
    ON erp.deliveries(updated_at, delivery_id);

CREATE INDEX IF NOT EXISTS idx_erp_delivery_lines_watermark
    ON erp.delivery_lines(updated_at, delivery_line_id);

CREATE INDEX IF NOT EXISTS idx_sap_customers_watermark
    ON sap.customers(updated_at, customer_id);

CREATE INDEX IF NOT EXISTS idx_sap_invoices_watermark
    ON sap.invoices(updated_at, invoice_id);

CREATE INDEX IF NOT EXISTS idx_sap_invoice_lines_watermark
    ON sap.invoice_lines(updated_at, invoice_line_id);

CREATE INDEX IF NOT EXISTS idx_sap_payments_watermark
    ON sap.payments(updated_at, payment_id);

CREATE INDEX IF NOT EXISTS idx_sap_allocations_watermark
    ON sap.payment_allocations(updated_at, allocation_id);

COMMIT;
