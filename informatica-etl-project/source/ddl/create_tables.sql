-- =====================================================
-- DDL Script: Create Tables for ETL Process
-- Purpose: Source, staging, and target tables
-- =====================================================

-- =====================================================
-- STAGING TABLES
-- =====================================================

-- Staging: Customers
CREATE TABLE stg_customers (
    customer_id         NUMBER(10) PRIMARY KEY,
    first_name          VARCHAR2(100),
    last_name           VARCHAR2(100),
    email               VARCHAR2(200),
    phone               VARCHAR2(50),
    birth_date          DATE,
    address_line1       VARCHAR2(200),
    address_line2       VARCHAR2(200),
    city                VARCHAR2(100),
    state               VARCHAR2(50),
    zip_code            VARCHAR2(20),
    country             VARCHAR2(50),
    registration_date   DATE,
    status              VARCHAR2(20),
    payment_history     VARCHAR2(50),
    batch_id            NUMBER(10),
    created_date        DATE DEFAULT SYSDATE,
    updated_date        DATE
);

CREATE INDEX idx_stg_cust_batch ON stg_customers(batch_id);
CREATE INDEX idx_stg_cust_email ON stg_customers(email);

-- Staging: Orders
CREATE TABLE stg_orders (
    order_id            NUMBER(15) PRIMARY KEY,
    customer_id         NUMBER(10) NOT NULL,
    order_date          DATE NOT NULL,
    order_amount        NUMBER(15,2),
    status              VARCHAR2(20),
    payment_method      VARCHAR2(50),
    shipping_address    VARCHAR2(500),
    return_flag         VARCHAR2(1),
    batch_id            NUMBER(10),
    created_date        DATE DEFAULT SYSDATE,
    updated_date        DATE
);

CREATE INDEX idx_stg_ord_batch ON stg_orders(batch_id);
CREATE INDEX idx_stg_ord_cust ON stg_orders(customer_id);
CREATE INDEX idx_stg_ord_date ON stg_orders(order_date);

-- Staging: Order Items
CREATE TABLE stg_order_items (
    order_item_id       NUMBER(15) PRIMARY KEY,
    order_id            NUMBER(15) NOT NULL,
    product_id          NUMBER(10) NOT NULL,
    quantity            NUMBER(10,2),
    unit_price          NUMBER(15,2),
    line_amount         NUMBER(15,2),
    discount_amount     NUMBER(15,2),
    tax_amount          NUMBER(15,2),
    batch_id            NUMBER(10),
    created_date        DATE DEFAULT SYSDATE
);

CREATE INDEX idx_stg_oi_batch ON stg_order_items(batch_id);
CREATE INDEX idx_stg_oi_order ON stg_order_items(order_id);
CREATE INDEX idx_stg_oi_prod ON stg_order_items(product_id);

-- =====================================================
-- TARGET TABLES (Data Warehouse)
-- =====================================================

-- Dimension: Customers
CREATE TABLE dim_customers (
    customer_key        NUMBER(10) PRIMARY KEY,
    customer_id         NUMBER(10) NOT NULL,
    first_name          VARCHAR2(100),
    last_name           VARCHAR2(100),
    full_name           VARCHAR2(200),
    email               VARCHAR2(200),
    phone               VARCHAR2(50),
    birth_date          DATE,
    age                 NUMBER(3),
    age_group           VARCHAR2(20),
    address_line1       VARCHAR2(200),
    address_line2       VARCHAR2(200),
    city                VARCHAR2(100),
    state               VARCHAR2(50),
    zip_code            VARCHAR2(20),
    country             VARCHAR2(50),
    registration_date   DATE,
    status              VARCHAR2(20),
    effective_date      DATE NOT NULL,
    expiry_date         DATE,
    current_flag        VARCHAR2(1) DEFAULT 'Y',
    created_date        DATE DEFAULT SYSDATE,
    updated_date        DATE
);

CREATE INDEX idx_dim_cust_id ON dim_customers(customer_id);
CREATE INDEX idx_dim_cust_curr ON dim_customers(current_flag);

-- Dimension: Products
CREATE TABLE dim_products (
    product_key         NUMBER(10) PRIMARY KEY,
    product_id          NUMBER(10) NOT NULL,
    product_name        VARCHAR2(200),
    product_description VARCHAR2(1000),
    category_id         NUMBER(10),
    category_name       VARCHAR2(100),
    subcategory_name    VARCHAR2(100),
    brand               VARCHAR2(100),
    unit_cost           NUMBER(15,2),
    unit_price          NUMBER(15,2),
    profit_margin       NUMBER(5,2),
    status              VARCHAR2(20),
    effective_date      DATE NOT NULL,
    expiry_date         DATE,
    current_flag        VARCHAR2(1) DEFAULT 'Y',
    created_date        DATE DEFAULT SYSDATE,
    updated_date        DATE
);

CREATE INDEX idx_dim_prod_id ON dim_products(product_id);
CREATE INDEX idx_dim_prod_cat ON dim_products(category_id);
CREATE INDEX idx_dim_prod_curr ON dim_products(current_flag);

-- Dimension: Date
CREATE TABLE dim_date (
    date_key            NUMBER(8) PRIMARY KEY,
    full_date           DATE NOT NULL,
    day_of_week         NUMBER(1),
    day_name            VARCHAR2(10),
    day_of_month        NUMBER(2),
    day_of_year         NUMBER(3),
    week_of_year        NUMBER(2),
    month_number        NUMBER(2),
    month_name          VARCHAR2(10),
    month_abbr          VARCHAR2(3),
    quarter             NUMBER(1),
    quarter_name        VARCHAR2(2),
    year                NUMBER(4),
    is_weekend          VARCHAR2(1),
    is_holiday          VARCHAR2(1),
    fiscal_year         NUMBER(4),
    fiscal_quarter      NUMBER(1),
    fiscal_month        NUMBER(2)
);

-- Fact: Orders
CREATE TABLE fact_orders (
    order_key           NUMBER(15) PRIMARY KEY,
    order_id            NUMBER(15) NOT NULL,
    customer_key        NUMBER(10) NOT NULL,
    order_date_key      NUMBER(8) NOT NULL,
    order_date          DATE NOT NULL,
    order_amount        NUMBER(15,2),
    discount_amount     NUMBER(15,2),
    tax_amount          NUMBER(15,2),
    shipping_amount     NUMBER(15,2),
    total_amount        NUMBER(15,2),
    item_count          NUMBER(10),
    status              VARCHAR2(20),
    payment_method      VARCHAR2(50),
    return_flag         VARCHAR2(1),
    created_date        DATE DEFAULT SYSDATE,
    updated_date        DATE,
    CONSTRAINT fk_fact_ord_cust FOREIGN KEY (customer_key) 
        REFERENCES dim_customers(customer_key),
    CONSTRAINT fk_fact_ord_date FOREIGN KEY (order_date_key) 
        REFERENCES dim_date(date_key)
);

CREATE INDEX idx_fact_ord_cust ON fact_orders(customer_key);
CREATE INDEX idx_fact_ord_date ON fact_orders(order_date_key);
CREATE INDEX idx_fact_ord_status ON fact_orders(status);

-- Fact: Order Items
CREATE TABLE fact_order_items (
    order_item_key      NUMBER(15) PRIMARY KEY,
    order_key           NUMBER(15) NOT NULL,
    product_key         NUMBER(10) NOT NULL,
    order_date_key      NUMBER(8) NOT NULL,
    quantity            NUMBER(10,2),
    unit_price          NUMBER(15,2),
    unit_cost           NUMBER(15,2),
    line_amount         NUMBER(15,2),
    discount_amount     NUMBER(15,2),
    tax_amount          NUMBER(15,2),
    profit_amount       NUMBER(15,2),
    profit_margin       NUMBER(5,2),
    created_date        DATE DEFAULT SYSDATE,
    CONSTRAINT fk_fact_oi_order FOREIGN KEY (order_key) 
        REFERENCES fact_orders(order_key),
    CONSTRAINT fk_fact_oi_prod FOREIGN KEY (product_key) 
        REFERENCES dim_products(product_key),
    CONSTRAINT fk_fact_oi_date FOREIGN KEY (order_date_key) 
        REFERENCES dim_date(date_key)
);

CREATE INDEX idx_fact_oi_order ON fact_order_items(order_key);
CREATE INDEX idx_fact_oi_prod ON fact_order_items(product_key);
CREATE INDEX idx_fact_oi_date ON fact_order_items(order_date_key);

-- =====================================================
-- AGGREGATE TABLES
-- =====================================================

-- Customer Metrics
CREATE TABLE stg_customer_metrics (
    customer_id             NUMBER(10),
    metric_date             DATE,
    total_revenue           NUMBER(15,2),
    avg_order_value         NUMBER(15,2),
    order_count             NUMBER(10),
    last_order_date         DATE,
    customer_lifetime_days  NUMBER(10),
    risk_score              NUMBER(5,2),
    segment_code            VARCHAR2(20),
    created_date            DATE DEFAULT SYSDATE,
    PRIMARY KEY (customer_id, metric_date)
);

-- Product Sales Aggregates
CREATE TABLE fact_product_sales (
    period_type         VARCHAR2(20),
    period_date         DATE,
    product_id          NUMBER(10),
    category_id         NUMBER(10),
    total_quantity      NUMBER(15,2),
    total_revenue       NUMBER(15,2),
    total_cost          NUMBER(15,2),
    total_profit        NUMBER(15,2),
    avg_unit_price      NUMBER(15,2),
    unique_customers    NUMBER(10),
    order_count         NUMBER(10),
    created_date        DATE DEFAULT SYSDATE,
    PRIMARY KEY (period_type, period_date, product_id)
);

-- =====================================================
-- CONTROL AND AUDIT TABLES
-- =====================================================

-- ETL Batch Control
CREATE TABLE etl_batch_control (
    batch_id            NUMBER(10) PRIMARY KEY,
    batch_name          VARCHAR2(100),
    source_system       VARCHAR2(50),
    start_time          TIMESTAMP,
    end_time            TIMESTAMP,
    status              VARCHAR2(20),
    records_read        NUMBER(15),
    records_processed   NUMBER(15),
    records_rejected    NUMBER(15),
    error_message       VARCHAR2(4000),
    created_date        DATE DEFAULT SYSDATE
);

-- Data Quality Validation Errors
CREATE TABLE dq_validation_errors (
    error_id            NUMBER(15) PRIMARY KEY,
    batch_id            NUMBER(10),
    table_name          VARCHAR2(100),
    column_name         VARCHAR2(100),
    error_type          VARCHAR2(50),
    record_id           NUMBER(15),
    error_message       VARCHAR2(4000),
    created_date        DATE DEFAULT SYSDATE
);

CREATE SEQUENCE seq_dq_error START WITH 1 INCREMENT BY 1;

-- ETL Error Log
CREATE TABLE etl_error_log (
    error_id            NUMBER(15) PRIMARY KEY,
    error_date          DATE,
    process_name        VARCHAR2(100),
    error_message       VARCHAR2(4000),
    error_stack         VARCHAR2(4000),
    customer_id         NUMBER(10),
    order_id            NUMBER(15),
    created_date        DATE DEFAULT SYSDATE
);

CREATE SEQUENCE seq_etl_error START WITH 1 INCREMENT BY 1;

-- Payment History (for risk scoring)
CREATE TABLE payment_history (
    payment_id          NUMBER(15) PRIMARY KEY,
    customer_id         NUMBER(10) NOT NULL,
    order_id            NUMBER(15),
    payment_date        DATE,
    payment_amount      NUMBER(15,2),
    payment_delay_days  NUMBER(5),
    created_date        DATE DEFAULT SYSDATE
);

CREATE INDEX idx_pay_hist_cust ON payment_history(customer_id);

-- =====================================================
-- REFERENCE TABLES
-- =====================================================

-- Customers (Source)
CREATE TABLE customers (
    customer_id         NUMBER(10) PRIMARY KEY,
    first_name          VARCHAR2(100),
    last_name           VARCHAR2(100),
    email               VARCHAR2(200),
    phone               VARCHAR2(50),
    birth_date          DATE,
    registration_date   DATE,
    status              VARCHAR2(20),
    payment_history     VARCHAR2(50),
    created_date        DATE DEFAULT SYSDATE
);

-- Orders (Source)
CREATE TABLE orders (
    order_id            NUMBER(15) PRIMARY KEY,
    customer_id         NUMBER(10) NOT NULL,
    order_date          DATE NOT NULL,
    order_amount        NUMBER(15,2),
    status              VARCHAR2(20),
    return_flag         VARCHAR2(1),
    created_date        DATE DEFAULT SYSDATE
);

-- Order Items (Source)
CREATE TABLE order_items (
    order_item_id       NUMBER(15) PRIMARY KEY,
    order_id            NUMBER(15) NOT NULL,
    product_id          NUMBER(10) NOT NULL,
    quantity            NUMBER(10,2),
    unit_price          NUMBER(15,2),
    line_amount         NUMBER(15,2),
    created_date        DATE DEFAULT SYSDATE
);

-- Products (Source)
CREATE TABLE products (
    product_id          NUMBER(10) PRIMARY KEY,
    product_name        VARCHAR2(200),
    category_id         NUMBER(10),
    unit_cost           NUMBER(15,2),
    unit_price          NUMBER(15,2),
    status              VARCHAR2(20),
    created_date        DATE DEFAULT SYSDATE
);

-- Sequences
CREATE SEQUENCE seq_customer_key START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE seq_product_key START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE seq_order_key START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE seq_order_item_key START WITH 1 INCREMENT BY 1;
CREATE SEQUENCE seq_batch_id START WITH 1 INCREMENT BY 1;

COMMIT;
