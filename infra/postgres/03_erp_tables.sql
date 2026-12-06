
BEGIN;

CREATE TABLE IF NOT EXISTS erp.customers (
    customer_id         VARCHAR(50) PRIMARY KEY,
    crm_account_id      VARCHAR(50),
    customer_name       VARCHAR(255) NOT NULL,
    tax_id              VARCHAR(50),
    email               VARCHAR(255),
    phone               VARCHAR(30),
    address             VARCHAR(255),
    city                VARCHAR(100),
    country             CHAR(2) NOT NULL DEFAULT 'MA',
    payment_terms_days  INTEGER NOT NULL DEFAULT 30,
    status              VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_erp_customer_payment_terms
        CHECK (payment_terms_days >= 0),

    CONSTRAINT chk_erp_customer_status
        CHECK (status IN ('ACTIVE', 'INACTIVE', 'BLOCKED')),

    CONSTRAINT chk_erp_customer_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS erp.products (
    product_id          VARCHAR(50) PRIMARY KEY,
    sku                 VARCHAR(50) UNIQUE NOT NULL,
    product_name        VARCHAR(255) NOT NULL,
    category            VARCHAR(100),
    subcategory         VARCHAR(100),
    unit_cost           NUMERIC(18,2) NOT NULL,
    list_price          NUMERIC(18,2) NOT NULL,
    currency            CHAR(3) NOT NULL DEFAULT 'MAD',
    status              VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_product_cost
        CHECK (unit_cost >= 0),

    CONSTRAINT chk_product_price
        CHECK (list_price >= 0),

    CONSTRAINT chk_product_status
        CHECK (status IN ('ACTIVE', 'INACTIVE', 'DISCONTINUED')),

    CONSTRAINT chk_product_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS erp.sales_orders (
    order_id                VARCHAR(50) PRIMARY KEY,
    customer_id             VARCHAR(50) NOT NULL,
    crm_opportunity_id      VARCHAR(50),
    order_date              TIMESTAMPTZ NOT NULL,
    expected_delivery_date  DATE,
    status                  VARCHAR(30) NOT NULL DEFAULT 'DRAFT',
    currency                CHAR(3) NOT NULL DEFAULT 'MAD',
    total_amount            NUMERIC(18,2) NOT NULL DEFAULT 0,

    created_at              TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_sales_order_customer
        FOREIGN KEY (customer_id)
        REFERENCES erp.customers(customer_id),

    CONSTRAINT chk_sales_order_amount
        CHECK (total_amount >= 0),

    CONSTRAINT chk_sales_order_status
        CHECK (
            status IN (
                'DRAFT',
                'CONFIRMED',
                'PARTIALLY_DELIVERED',
                'DELIVERED',
                'CANCELLED'
            )
        ),

    CONSTRAINT chk_sales_order_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS erp.sales_order_lines (
    order_line_id       VARCHAR(50) PRIMARY KEY,
    order_id            VARCHAR(50) NOT NULL,
    product_id          VARCHAR(50) NOT NULL,
    quantity            INTEGER NOT NULL,
    unit_price          NUMERIC(18,2) NOT NULL,
    unit_cost           NUMERIC(18,2) NOT NULL,
    discount_pct        NUMERIC(5,2) NOT NULL DEFAULT 0,
    line_amount         NUMERIC(18,2) NOT NULL,

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_order_line_order
        FOREIGN KEY (order_id)
        REFERENCES erp.sales_orders(order_id),

    CONSTRAINT fk_order_line_product
        FOREIGN KEY (product_id)
        REFERENCES erp.products(product_id),

    CONSTRAINT chk_order_line_quantity
        CHECK (quantity > 0),

    CONSTRAINT chk_order_line_price
        CHECK (unit_price >= 0),

    CONSTRAINT chk_order_line_cost
        CHECK (unit_cost >= 0),

    CONSTRAINT chk_order_line_discount
        CHECK (discount_pct BETWEEN 0 AND 100),

    CONSTRAINT chk_order_line_amount
        CHECK (line_amount >= 0),

    CONSTRAINT chk_order_line_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS erp.deliveries (
    delivery_id         VARCHAR(50) PRIMARY KEY,
    order_id            VARCHAR(50) NOT NULL,
    warehouse_code      VARCHAR(50) NOT NULL,
    scheduled_date      DATE NOT NULL,
    shipped_at          TIMESTAMPTZ,
    delivered_at        TIMESTAMPTZ,
    status              VARCHAR(30) NOT NULL DEFAULT 'PENDING',
    carrier             VARCHAR(100),
    tracking_number     VARCHAR(100),

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_delivery_order
        FOREIGN KEY (order_id)
        REFERENCES erp.sales_orders(order_id),

    CONSTRAINT chk_delivery_status
        CHECK (
            status IN (
                'PENDING',
                'SHIPPED',
                'DELIVERED',
                'CANCELLED'
            )
        ),

    CONSTRAINT chk_delivery_chronology
        CHECK (
            delivered_at IS NULL
            OR (
                shipped_at IS NOT NULL
                AND delivered_at >= shipped_at
            )
        ),

    CONSTRAINT chk_delivery_shipped_status
        CHECK (
            status NOT IN ('SHIPPED', 'DELIVERED')
            OR shipped_at IS NOT NULL
        ),

    CONSTRAINT chk_delivery_delivered_status
        CHECK (
            status <> 'DELIVERED'
            OR delivered_at IS NOT NULL
        ),

    CONSTRAINT chk_delivery_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS erp.delivery_lines (
    delivery_line_id    VARCHAR(50) PRIMARY KEY,
    delivery_id         VARCHAR(50) NOT NULL,
    order_line_id       VARCHAR(50) NOT NULL,
    quantity_shipped    INTEGER NOT NULL DEFAULT 0,
    quantity_delivered  INTEGER NOT NULL DEFAULT 0,

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_delivery_line_delivery
        FOREIGN KEY (delivery_id)
        REFERENCES erp.deliveries(delivery_id),

    CONSTRAINT fk_delivery_line_order_line
        FOREIGN KEY (order_line_id)
        REFERENCES erp.sales_order_lines(order_line_id),

    CONSTRAINT chk_delivery_line_shipped
        CHECK (quantity_shipped >= 0),

    CONSTRAINT chk_delivery_line_delivered
        CHECK (quantity_delivered >= 0),

    CONSTRAINT chk_delivery_line_quantities
        CHECK (quantity_delivered <= quantity_shipped),

    CONSTRAINT chk_delivery_line_timestamps
        CHECK (updated_at >= created_at)
);

COMMIT;
