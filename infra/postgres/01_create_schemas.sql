
BEGIN;

CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS sap;

COMMENT ON SCHEMA crm IS
    'Simulated Salesforce CRM source system';

COMMENT ON SCHEMA erp IS
    'Simulated Odoo ERP source system';

COMMENT ON SCHEMA sap IS
    'Simulated SAP Finance source system';

COMMIT;
