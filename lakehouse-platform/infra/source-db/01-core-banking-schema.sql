-- =============================================================================
-- Simulated operational system: "corebank" (a retail-banking OLTP database).
-- This is the upstream SOURCE the lakehouse ingests from. All data is synthetic.
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS core;

CREATE TABLE core.customers (
    customer_id        VARCHAR(10)  PRIMARY KEY,
    full_name          VARCHAR(120) NOT NULL,
    email              VARCHAR(160),
    phone              VARCHAR(30),
    national_id        VARCHAR(20),
    date_of_birth      DATE,
    city               VARCHAR(60),
    segment            VARCHAR(20),
    registration_date  DATE         NOT NULL,
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT now()
);
COMMENT ON TABLE  core.customers             IS 'Customer master record maintained by the core-banking system';
COMMENT ON COLUMN core.customers.email       IS 'PII - customer e-mail address';
COMMENT ON COLUMN core.customers.phone       IS 'PII - customer mobile number';
COMMENT ON COLUMN core.customers.national_id IS 'PII - national identity card number';

CREATE TABLE core.products (
    product_id        VARCHAR(10) PRIMARY KEY,
    product_name      VARCHAR(80) NOT NULL,
    product_category  VARCHAR(30) NOT NULL,
    fee_rate          NUMERIC(6,4) NOT NULL DEFAULT 0,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
COMMENT ON TABLE core.products IS 'Banking products / transaction types offered to customers';

-- No foreign keys on purpose: real sources are often messy, and the
-- silver layer must catch orphan rows, bad amounts and unknown currencies.
CREATE TABLE core.transactions (
    transaction_id    BIGSERIAL    PRIMARY KEY,
    txn_ref           VARCHAR(20)  NOT NULL,
    customer_id       VARCHAR(10),
    product_id        VARCHAR(10),
    amount            NUMERIC(14,2),
    currency          VARCHAR(5),
    channel           VARCHAR(10),
    status            VARCHAR(10),
    transaction_ts    TIMESTAMPTZ  NOT NULL,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX ix_transactions_created_at ON core.transactions (created_at);
COMMENT ON TABLE core.transactions IS 'Customer financial transactions (append-only ledger)';

-- ---------------------------------------------------------------------------
-- Deterministic synthetic seed
-- ---------------------------------------------------------------------------
SELECT setseed(0.2026);

INSERT INTO core.products (product_id, product_name, product_category, fee_rate) VALUES
 ('P01', 'Savings Transfer',  'TRANSFER', 0.0000),
 ('P02', 'Bill Payment',      'PAYMENT',  0.0050),
 ('P03', 'Merchant Payment',  'PAYMENT',  0.0100),
 ('P04', 'Cash Withdrawal',   'CASH',     0.0025),
 ('P05', 'International Remittance', 'TRANSFER', 0.0150);

WITH names AS (
  SELECT ARRAY['Sokha','Dara','Vanna','Sophea','Rithy','Chenda','Bopha','Piseth','Sreymom','Kosal',
               'Leakhena','Vuthy','Malis','Sovann','Nary','Rachana','Pich','Kanha','Visal','Thida'] AS first_names,
         ARRAY['Chan','Sok','Kim','Heng','Ly','Meas','Pen','Seng','Touch','Yim'] AS last_names,
         ARRAY['Phnom Penh','Phnom Penh','Siem Reap','Battambang','Kampong Cham','Sihanoukville'] AS cities,
         ARRAY['MASS','MASS','MASS','AFFLUENT','SME'] AS segments
)
INSERT INTO core.customers (customer_id, full_name, email, phone, national_id, date_of_birth,
                            city, segment, registration_date, updated_at)
SELECT 'C' || lpad(g::text, 4, '0'),
       fn || ' ' || ln,
       lower(fn) || '.' || lower(ln) || g || '@example.com',
       '+855 ' || (10 + floor(random()*89))::int || ' ' || lpad(floor(random()*999999)::int::text, 6, '0'),
       lpad(floor(random()*999999999)::bigint::text, 9, '0'),
       DATE '1960-01-01' + floor(random()*15000)::int,
       cities[1 + floor(random()*array_length(cities,1))::int],
       segments[1 + floor(random()*array_length(segments,1))::int],
       DATE '2024-01-01' + floor(random()*900)::int,
       TIMESTAMPTZ '2026-09-30 00:00:00+07'
FROM generate_series(1, 120) AS g,
     names,
     LATERAL (SELECT first_names[1 + floor(random()*20 + 0*g)::int] AS fn,
                     last_names[1 + floor(random()*10)::int]  AS ln) n;

-- 3,000 transactions across October-November 2026
INSERT INTO core.transactions (txn_ref, customer_id, product_id, amount, currency, channel, status,
                               transaction_ts, created_at)
SELECT 'T' || lpad(g::text, 8, '0'),
       'C' || lpad((1 + floor(random()*120))::int::text, 4, '0'),
       'P0' || (1 + floor(random()*5))::int,
       CASE WHEN cur = 'KHR' THEN round((random()*3200000 + 8000)::numeric, -2)
            ELSE round((random()*800 + 2)::numeric, 2) END,
       cur,
       (ARRAY['MOBILE','MOBILE','MOBILE','WEB','ATM','BRANCH'])[1 + floor(random()*6)::int],
       (ARRAY['SUCCESS','SUCCESS','SUCCESS','SUCCESS','FAILED','PENDING'])[1 + floor(random()*6)::int],
       ts, ts
FROM generate_series(1, 3000) AS g,
     LATERAL (SELECT (ARRAY['USD','USD','KHR'])[1 + floor(random()*3 + 0*g)::int] AS cur,
                     TIMESTAMPTZ '2026-10-01 06:00:00+07'
                       + (floor(random()*61) || ' days')::interval
                       + (floor(random()*57600) || ' seconds')::interval AS ts) x;

-- Deliberate data-quality problems for the silver layer to catch
INSERT INTO core.transactions (txn_ref, customer_id, product_id, amount, currency, channel, status, transaction_ts, created_at) VALUES
 ('T90000001', 'C9999', 'P01',  120.00, 'USD', 'MOBILE', 'SUCCESS', '2026-10-15 10:00:00+07', '2026-10-15 10:00:00+07'), -- orphan customer
 ('T90000002', 'C0001', 'P02',  -55.00, 'USD', 'WEB',    'SUCCESS', '2026-10-16 11:00:00+07', '2026-10-16 11:00:00+07'), -- negative amount
 ('T90000003', 'C0002', 'P03',   NULL,  'USD', 'ATM',    'FAILED',  '2026-10-17 12:00:00+07', '2026-10-17 12:00:00+07'), -- missing amount
 ('T90000004', 'C0003', 'P01',   80.00, 'usd ', 'mobile','success', '2026-10-18 13:00:00+07', '2026-10-18 13:00:00+07'), -- needs standardising
 ('T90000005', 'C0004', 'P02',   15.00, 'EUR', 'WEB',    'SUCCESS', '2026-10-19 14:00:00+07', '2026-10-19 14:00:00+07'), -- unsupported currency
 ('T00000010', 'C0005', 'P01',   42.00, 'USD', 'MOBILE', 'SUCCESS', '2026-10-20 15:00:00+07', '2026-10-20 15:00:00+07'); -- duplicate business key

-- ---------------------------------------------------------------------------
-- Least-privilege, read-only account for ingestion and metadata crawling
-- ---------------------------------------------------------------------------
\getenv reader_pw SOURCE_DB_READER_PASSWORD
CREATE ROLE lakehouse_reader LOGIN PASSWORD :'reader_pw';
GRANT USAGE ON SCHEMA core TO lakehouse_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA core TO lakehouse_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA core GRANT SELECT ON TABLES TO lakehouse_reader;
