CREATE CATALOG IF NOT EXISTS order_to_cash;

USE CATALOG order_to_cash;

CREATE SCHEMA IF NOT EXISTS landing
COMMENT 'Original source files and CDC events';

CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Raw transactional Delta tables';

CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Validated and standardized business entities';

CREATE SCHEMA IF NOT EXISTS gold
COMMENT 'Dimensional models and business KPIs';

CREATE SCHEMA IF NOT EXISTS ops
COMMENT 'Operational metadata, auditing and reconciliation';

CREATE VOLUME IF NOT EXISTS landing.raw_files
COMMENT 'Original source files and CDC event storage';

-- Validation
SHOW SCHEMAS IN order_to_cash;

SHOW VOLUMES IN order_to_cash.landing;