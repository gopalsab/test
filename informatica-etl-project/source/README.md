# Informatica ETL Project with Oracle PL/SQL

A comprehensive ETL solution using Informatica PowerCenter with Oracle PL/SQL stored procedures for complex data transformations, aggregations, and business logic.

## Project Overview

This project demonstrates enterprise-level ETL patterns including:
- **Customer Analytics**: RFM segmentation, risk scoring, lifetime value calculations
- **Data Quality**: Validation, cleansing, and referential integrity checks
- **Product Sales Aggregation**: Daily, weekly, and monthly sales rollups
- **SCD Type 2**: Slowly Changing Dimension implementation for customer data

## Architecture

```
Source Systems (Oracle DB)
    ↓
Staging Tables (STG_*)
    ↓
PL/SQL Stored Procedures (Data Quality & Transformation)
    ↓
Informatica Mappings (ETL Logic)
    ↓
Data Warehouse (DIM_*, FACT_*)
```

## Directory Structure

```
informatica-etl-project/
└── source/
    ├── ddl/                    # Database table definitions
    │   └── create_tables.sql
    ├── plsql/                  # Oracle stored procedures & functions
    │   ├── fn_get_customer_segment.sql
    │   ├── fn_calculate_risk_score.sql
    │   ├── sp_calculate_customer_metrics.sql
    │   ├── sp_aggregate_product_sales.sql
    │   ├── sp_validate_customer_data.sql
    │   ├── sp_cleanse_address_data.sql
    │   ├── sp_check_referential_integrity.sql
    │   └── install_all_procedures.sql
    ├── mappings/               # Informatica mapping XMLs
    │   └── m_customer_dimension_scd2.xml
    ├── workflows/              # Informatica workflow definitions
    ├── sessions/               # Informatica session configurations
    ├── transformations/        # Reusable transformations
    └── documentation/          # Technical documentation
```

## PL/SQL Components

### Functions

#### fn_get_customer_segment
Determines customer segment based on RFM analysis:
- **PLATINUM**: High value ($10K+), recently active
- **GOLD**: Medium-high value ($5K+), recently active
- **SILVER**: Frequent buyers (5+ orders), recently active
- **BRONZE**: Active but low value
- **AT_RISK**: Inactive 90+ days
- **DORMANT**: Inactive 180+ days

**Usage:**
```sql
SELECT fn_get_customer_segment(
    customer_id => 12345,
    total_revenue => 15000,
    order_count => 25,
    last_order_days => 30
) FROM DUAL;
```

#### fn_calculate_risk_score
Calculates customer credit risk score (0-100):
- Considers payment history, late payments, return rates
- Higher score = lower risk
- Used for credit limit decisions

**Usage:**
```sql
SELECT fn_calculate_risk_score(
    customer_id => 12345,
    payment_history => 'GOOD',
    return_rate => 0.05
) FROM DUAL;
```

### Stored Procedures

#### sp_calculate_customer_metrics
Comprehensive customer metrics calculation with batch processing:
- Total revenue, average order value, order count
- Customer lifetime days, risk score, segment
- Batch processing with configurable commit frequency
- Error logging and recovery

**Parameters:**
- `p_start_date` (IN): Start date for metrics calculation
- `p_end_date` (IN): End date for metrics calculation
- `p_batch_size` (IN): Records per batch (default: 1000)
- `p_commit_freq` (IN): Commit frequency (default: 5000)
- `p_status` (OUT): SUCCESS/FAILED/ERROR
- `p_records_processed` (OUT): Total records processed
- `p_error_count` (OUT): Number of errors

**Usage:**
```sql
DECLARE
    v_status VARCHAR2(20);
    v_processed NUMBER;
    v_errors NUMBER;
BEGIN
    sp_calculate_customer_metrics(
        p_start_date => DATE '2024-01-01',
        p_end_date => DATE '2024-12-31',
        p_batch_size => 1000,
        p_commit_freq => 5000,
        p_status => v_status,
        p_records_processed => v_processed,
        p_error_count => v_errors
    );
    
    DBMS_OUTPUT.PUT_LINE('Status: ' || v_status);
    DBMS_OUTPUT.PUT_LINE('Processed: ' || v_processed);
    DBMS_OUTPUT.PUT_LINE('Errors: ' || v_errors);
END;
/
```

#### sp_aggregate_product_sales
Aggregates product sales by time period (DAILY/WEEKLY/MONTHLY):
- Total quantity, revenue, cost, profit
- Unique customers, order count
- Average unit price

**Parameters:**
- `p_period_type` (IN): DAILY, WEEKLY, or MONTHLY
- `p_start_date` (IN): Start date
- `p_end_date` (IN): End date
- `p_status` (OUT): SUCCESS/FAILED
- `p_rows_inserted` (OUT): Number of rows inserted

**Usage:**
```sql
DECLARE
    v_status VARCHAR2(20);
    v_rows NUMBER;
BEGIN
    sp_aggregate_product_sales(
        p_period_type => 'MONTHLY',
        p_start_date => DATE '2024-01-01',
        p_end_date => DATE '2024-12-31',
        p_status => v_status,
        p_rows_inserted => v_rows
    );
END;
/
```

#### sp_validate_customer_data
Comprehensive data quality validation:
- Email format validation (regex)
- Phone number validation
- Mandatory field checks
- Duplicate detection
- Date range validation
- State code validation

**Parameters:**
- `p_batch_id` (IN): Batch ID to validate
- `p_error_threshold` (IN): Error rate threshold % (default: 5)
- `p_status` (OUT): SUCCESS/FAILED/ERROR
- `p_total_records` (OUT): Total records validated
- `p_error_count` (OUT): Number of errors found
- `p_error_rate` (OUT): Error rate percentage

**Usage:**
```sql
DECLARE
    v_status VARCHAR2(20);
    v_total NUMBER;
    v_errors NUMBER;
    v_rate NUMBER;
BEGIN
    sp_validate_customer_data(
        p_batch_id => 12345,
        p_error_threshold => 5,
        p_status => v_status,
        p_total_records => v_total,
        p_error_count => v_errors,
        p_error_rate => v_rate
    );
END;
/
```

#### sp_cleanse_address_data
Standardizes and cleanses address information:
- State abbreviation standardization (all 50 US states)
- Street type standardization (St, Ave, Blvd, Rd, Dr)
- Extra space removal
- Zip code formatting (12345 or 12345-6789)
- City name capitalization
- Field trimming

**Parameters:**
- `p_batch_id` (IN): Batch ID to cleanse
- `p_status` (OUT): SUCCESS/FAILED
- `p_updated_count` (OUT): Number of records updated

**Usage:**
```sql
DECLARE
    v_status VARCHAR2(20);
    v_updated NUMBER;
BEGIN
    sp_cleanse_address_data(
        p_batch_id => 12345,
        p_status => v_status,
        p_updated_count => v_updated
    );
END;
/
```

#### sp_check_referential_integrity
Validates foreign key relationships:
- Customer references in orders
- Order references in order items
- Product references in order items
- Logs orphan records

**Parameters:**
- `p_table_name` (IN): STG_ORDERS or STG_ORDER_ITEMS
- `p_batch_id` (IN): Batch ID to check
- `p_status` (OUT): SUCCESS/FAILED/ERROR
- `p_orphan_count` (OUT): Number of orphan records

**Usage:**
```sql
DECLARE
    v_status VARCHAR2(20);
    v_orphans NUMBER;
BEGIN
    sp_check_referential_integrity(
        p_table_name => 'STG_ORDER_ITEMS',
        p_batch_id => 12345,
        p_status => v_status,
        p_orphan_count => v_orphans
    );
END;
/
```

## Installation

### Prerequisites
- Oracle Database 11g or higher
- Informatica PowerCenter 10.x or higher
- Oracle SQL*Plus or SQL Developer
- Appropriate database privileges (CREATE TABLE, CREATE PROCEDURE, etc.)

### Step 1: Create Database Objects

```bash
# Connect to Oracle database
sqlplus username/password@database

# Create tables
@source/ddl/create_tables.sql

# Install PL/SQL objects
cd source/plsql
@install_all_procedures.sql
```

### Step 2: Verify Installation

```sql
-- Check for invalid objects
SELECT object_name, object_type, status
FROM user_objects
WHERE status = 'INVALID'
AND object_name LIKE 'SP_%' OR object_name LIKE 'FN_%';

-- Should return no rows
```

### Step 3: Grant Permissions

```sql
-- Grant execute to Informatica user
GRANT EXECUTE ON fn_get_customer_segment TO informatica_user;
GRANT EXECUTE ON fn_calculate_risk_score TO informatica_user;
GRANT EXECUTE ON sp_calculate_customer_metrics TO informatica_user;
GRANT EXECUTE ON sp_aggregate_product_sales TO informatica_user;
GRANT EXECUTE ON sp_validate_customer_data TO informatica_user;
GRANT EXECUTE ON sp_cleanse_address_data TO informatica_user;
GRANT EXECUTE ON sp_check_referential_integrity TO informatica_user;
```

## Informatica Integration

### Using Stored Procedures in Informatica

1. **Source Qualifier Transformation**
   - Use SQL Override to call stored procedures
   - Example: `SELECT * FROM TABLE(sp_get_data($$BATCH_ID))`

2. **Pre-SQL / Post-SQL**
   - Execute procedures before/after session
   - Example Pre-SQL: `CALL sp_validate_customer_data($$BATCH_ID, 5)`
   - Example Post-SQL: `CALL sp_aggregate_product_sales('DAILY', $$START_DATE, $$END_DATE)`

3. **Stored Procedure Transformation**
   - Direct procedure calls within mapping
   - Pass parameters from pipeline
   - Capture output parameters

### Example Workflow

```
1. Session: Load Staging Tables
   ↓
2. Pre-SQL: sp_validate_customer_data
   ↓
3. Pre-SQL: sp_cleanse_address_data
   ↓
4. Pre-SQL: sp_check_referential_integrity
   ↓
5. Mapping: m_customer_dimension_scd2
   ↓
6. Post-SQL: sp_calculate_customer_metrics
   ↓
7. Post-SQL: sp_aggregate_product_sales
```

## Data Quality Framework

### Validation Rules

| Check Type | Description | Threshold |
|------------|-------------|-----------|
| Email Format | RFC 5322 compliant | 100% |
| Phone Format | 10-15 digits | 95% |
| Mandatory Fields | NOT NULL constraints | 100% |
| Duplicates | Email uniqueness | 100% |
| Date Range | Valid birth dates | 99% |
| State Codes | 2-character codes | 95% |

### Error Handling

All errors are logged to `dq_validation_errors` table:
```sql
SELECT 
    batch_id,
    table_name,
    error_type,
    COUNT(*) as error_count
FROM dq_validation_errors
WHERE batch_id = 12345
GROUP BY batch_id, table_name, error_type;
```

## Performance Tuning

### Batch Processing
- Default batch size: 1000 records
- Configurable commit frequency: 5000 records
- Bulk collect for optimal performance

### Indexing Strategy
```sql
-- Staging tables
CREATE INDEX idx_stg_cust_batch ON stg_customers(batch_id);
CREATE INDEX idx_stg_ord_batch ON stg_orders(batch_id);

-- Dimension tables
CREATE INDEX idx_dim_cust_id ON dim_customers(customer_id);
CREATE INDEX idx_dim_cust_curr ON dim_customers(current_flag);

-- Fact tables
CREATE INDEX idx_fact_ord_cust ON fact_orders(customer_key);
CREATE INDEX idx_fact_ord_date ON fact_orders(order_date_key);
```

## Monitoring & Logging

### ETL Batch Control
```sql
SELECT 
    batch_id,
    batch_name,
    status,
    records_processed,
    records_rejected,
    ROUND((end_time - start_time) * 24 * 60, 2) as duration_minutes
FROM etl_batch_control
ORDER BY start_time DESC;
```

### Error Log
```sql
SELECT 
    error_date,
    process_name,
    COUNT(*) as error_count
FROM etl_error_log
WHERE error_date >= TRUNC(SYSDATE)
GROUP BY error_date, process_name;
```

## Best Practices

1. **Always validate before loading**: Run data quality checks in Pre-SQL
2. **Use batch processing**: Configure appropriate batch sizes for your data volume
3. **Monitor error rates**: Set appropriate thresholds for data quality
4. **Log everything**: Use ETL control tables for audit trail
5. **Test with small batches**: Validate logic before full production runs
6. **Use parameters**: Make procedures configurable with parameters
7. **Handle exceptions**: Implement proper error handling and recovery

## Troubleshooting

### Common Issues

**Issue**: Procedure compilation errors
```sql
-- Check errors
SHOW ERRORS PROCEDURE sp_calculate_customer_metrics;

-- Recompile
ALTER PROCEDURE sp_calculate_customer_metrics COMPILE;
```

**Issue**: Performance degradation
```sql
-- Gather statistics
EXEC DBMS_STATS.GATHER_TABLE_STATS('SCHEMA_NAME', 'STG_CUSTOMERS');

-- Rebuild indexes
ALTER INDEX idx_stg_cust_batch REBUILD;
```

**Issue**: High error rates
```sql
-- Analyze errors
SELECT error_type, COUNT(*) 
FROM dq_validation_errors 
WHERE batch_id = 12345 
GROUP BY error_type;
```

## License

This project is provided as-is for educational and demonstration purposes.

## Author

Created for Informatica ETL with Oracle PL/SQL integration
