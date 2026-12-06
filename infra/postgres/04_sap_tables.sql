
BEGIN;


CREATE TABLE IF NOT EXISTS sap.customers (
    customer_id         VARCHAR(50) PRIMARY KEY,
    erp_customer_id     VARCHAR(50),
    legal_name          VARCHAR(255) NOT NULL,
    tax_id              VARCHAR(50),
    billing_address     VARCHAR(255),
    city                VARCHAR(100),
    country             CHAR(2) NOT NULL DEFAULT 'MA',
    payment_terms_days  INTEGER NOT NULL DEFAULT 30,
    credit_limit        NUMERIC(18,2) NOT NULL DEFAULT 0,
    currency            CHAR(3) NOT NULL DEFAULT 'MAD',
    status              VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_sap_customer_payment_terms
        CHECK (payment_terms_days >= 0),

    CONSTRAINT chk_sap_customer_credit_limit
        CHECK (credit_limit >= 0),

    CONSTRAINT chk_sap_customer_status
        CHECK (status IN ('ACTIVE', 'INACTIVE', 'BLOCKED')),

    CONSTRAINT chk_sap_customer_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS sap.invoices (
    invoice_id          VARCHAR(50) PRIMARY KEY,
    customer_id         VARCHAR(50) NOT NULL,
    erp_order_id        VARCHAR(50) NOT NULL,
    invoice_date        DATE NOT NULL,
    due_date            DATE NOT NULL,
    currency            CHAR(3) NOT NULL DEFAULT 'MAD',
    total_amount        NUMERIC(18,2) NOT NULL,
    status              VARCHAR(30) NOT NULL DEFAULT 'DRAFT',

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_invoice_customer
        FOREIGN KEY (customer_id)
        REFERENCES sap.customers(customer_id),

    CONSTRAINT chk_invoice_amount
        CHECK (total_amount >= 0),

    CONSTRAINT chk_invoice_due_date
        CHECK (due_date >= invoice_date),

    CONSTRAINT chk_invoice_status
        CHECK (
            status IN (
                'DRAFT',
                'OPEN',
                'PARTIALLY_PAID',
                'PAID',
                'CANCELLED'
            )
        ),

    CONSTRAINT chk_invoice_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS sap.invoice_lines (
    invoice_line_id         VARCHAR(50) PRIMARY KEY,
    invoice_id              VARCHAR(50) NOT NULL,
    erp_order_line_id       VARCHAR(50) NOT NULL,
    erp_delivery_line_id    VARCHAR(50) NOT NULL,
    quantity                INTEGER NOT NULL,
    unit_price              NUMERIC(18,2) NOT NULL,
    discount_pct            NUMERIC(5,2) NOT NULL DEFAULT 0,
    line_amount             NUMERIC(18,2) NOT NULL,

    created_at              TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_invoice_line_invoice
        FOREIGN KEY (invoice_id)
        REFERENCES sap.invoices(invoice_id),

    CONSTRAINT chk_invoice_line_quantity
        CHECK (quantity > 0),

    CONSTRAINT chk_invoice_line_price
        CHECK (unit_price >= 0),

    CONSTRAINT chk_invoice_line_discount
        CHECK (discount_pct BETWEEN 0 AND 100),

    CONSTRAINT chk_invoice_line_amount
        CHECK (line_amount >= 0),

    CONSTRAINT chk_invoice_line_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS sap.payments (
    payment_id          VARCHAR(50) PRIMARY KEY,
    customer_id         VARCHAR(50) NOT NULL,
    payment_date        DATE NOT NULL,
    amount              NUMERIC(18,2) NOT NULL,
    currency            CHAR(3) NOT NULL DEFAULT 'MAD',
    payment_method      VARCHAR(30) NOT NULL,
    payment_reference   VARCHAR(100),
    status              VARCHAR(30) NOT NULL DEFAULT 'PENDING',

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_payment_customer
        FOREIGN KEY (customer_id)
        REFERENCES sap.customers(customer_id),

    CONSTRAINT chk_payment_amount
        CHECK (amount > 0),

    CONSTRAINT chk_payment_method
        CHECK (
            payment_method IN (
                'BANK_TRANSFER',
                'CHEQUE',
                'CARD',
                'CASH'
            )
        ),

    CONSTRAINT chk_payment_status
        CHECK (
            status IN (
                'PENDING',
                'CONFIRMED',
                'FAILED',
                'CANCELLED'
            )
        ),

    CONSTRAINT chk_payment_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS sap.payment_allocations (
    allocation_id       VARCHAR(50) PRIMARY KEY,
    payment_id          VARCHAR(50) NOT NULL,
    invoice_id          VARCHAR(50) NOT NULL,
    allocated_amount    NUMERIC(18,2) NOT NULL,
    allocation_date     DATE NOT NULL,

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_allocation_payment
        FOREIGN KEY (payment_id)
        REFERENCES sap.payments(payment_id),

    CONSTRAINT fk_allocation_invoice
        FOREIGN KEY (invoice_id)
        REFERENCES sap.invoices(invoice_id),

    CONSTRAINT chk_allocation_amount
        CHECK (allocated_amount > 0),

    CONSTRAINT chk_allocation_timestamps
        CHECK (updated_at >= created_at)
);

COMMIT;
