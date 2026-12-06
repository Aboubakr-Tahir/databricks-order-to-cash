
BEGIN;

CREATE TABLE IF NOT EXISTS crm.accounts (
    account_id          VARCHAR(50) PRIMARY KEY,
    account_name        VARCHAR(255) NOT NULL,
    tax_id              VARCHAR(50),
    industry            VARCHAR(100),
    customer_segment    VARCHAR(50),
    email               VARCHAR(255),
    city                VARCHAR(100),
    country             CHAR(2) NOT NULL DEFAULT 'MA',
    status              VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_account_status
        CHECK (status IN ('ACTIVE', 'INACTIVE', 'PROSPECT')),

    CONSTRAINT chk_account_timestamps
        CHECK (updated_at >= created_at)
);


CREATE TABLE IF NOT EXISTS crm.opportunities (
    opportunity_id      VARCHAR(50) PRIMARY KEY,
    account_id          VARCHAR(50) NOT NULL,
    opportunity_name    VARCHAR(255) NOT NULL,
    estimated_amount    NUMERIC(18,2) NOT NULL,
    currency            CHAR(3) NOT NULL DEFAULT 'MAD',
    stage               VARCHAR(30) NOT NULL,
    probability         NUMERIC(5,2) NOT NULL,
    expected_close_date DATE,
    actual_close_date   DATE,

    created_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_opportunity_account
        FOREIGN KEY (account_id)
        REFERENCES crm.accounts(account_id),

    CONSTRAINT chk_opportunity_amount
        CHECK (estimated_amount >= 0),

    CONSTRAINT chk_opportunity_probability
        CHECK (probability BETWEEN 0 AND 100),

    CONSTRAINT chk_opportunity_stage
        CHECK (
            stage IN (
                'PROSPECTING',
                'QUALIFICATION',
                'PROPOSAL',
                'NEGOTIATION',
                'CLOSED_WON',
                'CLOSED_LOST'
            )
        ),

    CONSTRAINT chk_opportunity_closed_date
        CHECK (
            (
                stage IN ('CLOSED_WON', 'CLOSED_LOST')
                AND actual_close_date IS NOT NULL
            )
            OR
            (
                stage NOT IN ('CLOSED_WON', 'CLOSED_LOST')
                AND actual_close_date IS NULL
            )
        ),

    CONSTRAINT chk_opportunity_closed_probability
        CHECK (
            (stage = 'CLOSED_WON' AND probability = 100)
            OR
            (stage = 'CLOSED_LOST' AND probability = 0)
            OR
            (stage NOT IN ('CLOSED_WON', 'CLOSED_LOST'))
        ),

    CONSTRAINT chk_opportunity_timestamps
        CHECK (updated_at >= created_at)
);

COMMIT;
