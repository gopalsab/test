# Informatica Scripts Guide

## Overview

This document provides detailed information about all Informatica PowerCenter scripts (mappings, workflows, sessions, and transformations) in this ETL project.

## Directory Structure

```
informatica-etl-project/source/
├── mappings/                   # Informatica mapping XML files
│   ├── m_customer_dimension_scd2.xml
│   └── m_fact_orders_load.xml
├── workflows/                  # Workflow XML files
│   └── wf_customer_analytics_daily.xml
├── sessions/                   # Session configuration files
│   └── session_config.xml
├── transformations/            # Reusable transformation files
│   └── reusable_transformations.xml
├── plsql/                      # Oracle stored procedures
└── ddl/                        # Database DDL scripts
```

## Mappings

### 1. m_customer_dimension_scd2.xml

**Purpose**: Load customer dimension table with Slowly Changing Dimension Type 2 logic

**Source**: `stg_customers`

**Target**: `dim_customers`

**Transformations**:
- **SQ_STG_CUSTOMERS**: Source Qualifier with SQL override to filter by batch_id
- **EXP_CUSTOMER_TRANSFORM**: Expression transformation to calculate:
  - `FULL_NAME`: Concatenation of first and last name
  - `AGE`: Calculated from birth date
  - `AGE_GROUP`: Categorized age groups (YOUNG, MIDDLE_AGE, SENIOR, ELDERLY)
  - `EFFECTIVE_DATE`: Current date for new records
  - `EXPIRY_DATE`: Default to 12/31/9999
  - `CURRENT_FLAG`: Set to 'Y' for active records

- **LKP_EXISTING_CUSTOMER**: Lookup transformation to find existing customer records
  - Lookup on `customer_id` where `current_flag = 'Y'`
  - Returns customer_key, email, phone, address for comparison

- **RTR_SCD_LOGIC**: Router transformation with three groups:
  - **NEW_RECORDS**: Customer doesn't exist (ISNULL(LKP_CUSTOMER_KEY))
  - **CHANGED_RECORDS**: Customer exists but attributes changed
  - **UNCHANGED_RECORDS**: Customer exists with no changes

- **SEQ_CUSTOMER_KEY**: Sequence generator for surrogate keys
  - Start: 1, Increment: 1

- **UPD_EXPIRE_OLD_RECORDS**: Update strategy for changed records
  - Sets `expiry_date = SYSDATE - 1`
  - Sets `current_flag = 'N'`
  - Update strategy: DD_UPDATE

- **UPD_INSERT_NEW_RECORDS**: Update strategy for new/changed records
  - Update strategy: DD_INSERT

**Key Features**:
- Implements SCD Type 2 to track historical changes
- Maintains current and historical records
- Uses effective and expiry dates for temporal tracking
- Handles inserts and updates in single mapping

**Parameters**:
- `$$BATCH_ID`: Batch identifier for filtering source data

**Usage**:
```sql
-- Import mapping into PowerCenter Repository
-- Configure source and target connections
-- Set parameter $$BATCH_ID in session
-- Run session with "Treat Source Rows As: Data Driven"
```

---

### 2. m_fact_orders_load.xml

**Purpose**: Load fact_orders table with dimension lookups and aggregations

**Source**: `stg_orders`

**Target**: `fact_orders`

**Transformations**:
- **SQ_STG_ORDERS**: Source Qualifier
  - Filters by batch_id and status = 'COMPLETED'
  - Selects order header information

- **LKP_CUSTOMER_KEY**: Lookup customer dimension
  - Returns customer_key for given customer_id
  - Filters on current_flag = 'Y'

- **LKP_DATE_KEY**: Lookup date dimension
  - Returns date_key for order_date
  - Uses TRUNC to match on date only

- **AGG_ORDER_TOTALS**: Aggregator transformation
  - Groups by ORDER_ID
  - Calculates:
    - SUM(DISCOUNT_AMOUNT)
    - SUM(TAX_AMOUNT)
    - COUNT(*) as ITEM_COUNT

- **EXP_CALCULATE_TOTALS**: Expression transformation
  - `SHIPPING_AMOUNT = ORDER_AMOUNT * 0.1`
  - `TOTAL_AMOUNT = ORDER_AMOUNT + TAX_AMOUNT + SHIPPING_AMOUNT`

- **FIL_VALID_ORDERS**: Filter transformation
  - Removes records with NULL customer_key or date_key
  - Ensures referential integrity

- **SEQ_ORDER_KEY**: Sequence generator
  - Generates surrogate keys for fact table

- **UPD_INSERT_ORDERS**: Update strategy
  - All records marked as DD_INSERT

**Key Features**:
- Dimension lookups for customer and date
- Aggregation of order line items
- Calculated fields for shipping and totals
- Data quality filtering
- Surrogate key generation

**Parameters**:
- `$$BATCH_ID`: Batch identifier

---

## Workflows

### wf_customer_analytics_daily.xml

**Purpose**: Complete daily ETL workflow for customer analytics

**Schedule**: Daily at 2:00 AM

**Workflow Variables**:
- `$$BATCH_ID`: Generated batch identifier (Integer, persistent)
- `$$START_DATE`: Start date for processing (Date, default: SYSDATE-1)
- `$$END_DATE`: End date for processing (Date, default: SYSDATE)
- `$$ERROR_THRESHOLD`: Data quality error threshold % (Integer, default: 5)

**Workflow Tasks** (in execution order):

1. **Start**: Workflow start task

2. **s_generate_batch_id**: Generate unique batch ID
   - Mapping: m_generate_batch_id
   - Populates $$BATCH_ID variable

3. **s_load_stg_customers**: Load customer staging table
   - Mapping: m_load_stg_customers
   - Uses $$BATCH_ID parameter

4. **s_validate_customer_data**: Data quality validation
   - Pre-SQL: Calls `sp_validate_customer_data`
   - Validates email, phone, mandatory fields, duplicates, dates
   - Fails if error rate > $$ERROR_THRESHOLD

5. **dec_validation_passed**: Decision task
   - Condition: `$s_validate_customer_data.Status = SUCCEEDED`
   - Routes to cleansing or failure notification

6. **s_cleanse_address_data**: Address data cleansing
   - Pre-SQL: Calls `sp_cleanse_address_data`
   - Standardizes addresses, states, zip codes

7. **s_load_stg_orders**: Load order staging table
   - Mapping: m_load_stg_orders
   - Post-SQL: Calls `sp_check_referential_integrity`

8. **s_load_dim_customers**: Load customer dimension
   - Mapping: m_customer_dimension_scd2
   - Implements SCD Type 2 logic

9. **s_load_fact_orders**: Load order facts
   - Mapping: m_fact_orders_load
   - Performs dimension lookups

10. **s_calculate_metrics**: Calculate customer metrics
    - Pre-SQL: Calls `sp_calculate_customer_metrics`
    - Calculates RFM, risk scores, segments

11. **s_aggregate_sales**: Aggregate product sales
    - Pre-SQL: Calls `sp_aggregate_product_sales`
    - Creates daily sales aggregates

12. **email_success**: Success notification
    - Sends email to etl_team@company.com
    - Includes batch details and status

13. **email_failure**: Failure notification
    - Triggered on validation failure
    - Includes error details

**Workflow Links**:
```
Start → Generate Batch ID → Load Customers → Validate
                                                ↓
                                          Decision
                                          ↙      ↘
                                    Cleanse    Email Failure
                                       ↓
                                  Load Orders
                                       ↓
                              Load Dim Customers
                                       ↓
                               Load Fact Orders
                                       ↓
                            Calculate Metrics
                                       ↓
                             Aggregate Sales
                                       ↓
                                Email Success
```

**Error Handling**:
- Each session checks predecessor status
- Decision task routes based on validation results
- Email notifications for success/failure
- All errors logged to `etl_error_log` table

---

## Session Configurations

### session_config.xml

Contains reusable session configurations:

#### 1. default_session_config

**Purpose**: Standard configuration for most ETL sessions

**Settings**:
- Tracing Level: Normal
- Save logs: Last 10 runs
- Stop on errors: 0 (continue on errors)
- DTM buffer size: Auto
- Collect performance data: Yes
- Commit type: Target
- Commit interval: 10000

**Connections**:
- ORA_SOURCE: Source database connection
- ORA_TARGET: Target database connection

**Use Cases**:
- Standard dimension loads
- Fact table loads
- Lookup-heavy mappings

---

#### 2. high_performance_config

**Purpose**: Optimized for large data volumes

**Settings**:
- Tracing Level: Terse (minimal logging)
- DTM buffer size: 12MB
- Commit interval: 50000
- Partitioning: Enabled (4 partitions)
- Bulk mode: Yes
- Target load type: Bulk

**Use Cases**:
- Large fact table loads (millions of rows)
- Historical data loads
- Year-end processing

**Performance Tips**:
- Disable constraint checking during load
- Use pass-through partitioning
- Increase commit interval
- Use bulk loading when possible

---

#### 3. data_quality_config

**Purpose**: Enhanced logging for data quality sessions

**Settings**:
- Tracing Level: Verbose
- Save logs: Last 30 runs
- Stop on errors: 100
- Error log type: Relational database
- Error log table: ETL_ERROR_LOG

**Use Cases**:
- Data validation sessions
- Initial data loads
- Troubleshooting data issues

**Features**:
- Detailed logging for debugging
- Stops after 100 errors
- Logs errors to database table
- Fails on pre/post-SQL errors

---

#### 4. incremental_load_config

**Purpose**: Delta/incremental load processing

**Settings**:
- Treat source rows as: Data driven
- Insert: Yes
- Update as Update: Yes
- Delete: Yes
- Truncate target: No

**Use Cases**:
- CDC (Change Data Capture) loads
- Incremental dimension updates
- Delta fact loads

---

## Reusable Transformations

### reusable_transformations.xml

#### 1. EXP_DATE_CALCULATIONS

**Purpose**: Standard date calculations

**Input**: INPUT_DATE (date)

**Outputs**:
- DATE_KEY: YYYYMMDD format (number)
- YEAR: 4-digit year
- MONTH: Month number (1-12)
- DAY: Day of month (1-31)
- QUARTER: Quarter (1-4)
- MONTH_NAME: Full month name
- DAY_NAME: Full day name
- WEEK_OF_YEAR: Week number (1-52)
- IS_WEEKEND: 'Y' or 'N'

**Usage**: Connect to any date field requiring standardization

---

#### 2. EXP_AUDIT_COLUMNS

**Purpose**: Populate standard audit columns

**Outputs**:
- CREATED_DATE: SYSDATE
- UPDATED_DATE: SYSDATE
- CREATED_BY: 'INFORMATICA_ETL'
- UPDATED_BY: 'INFORMATICA_ETL'
- RECORD_VERSION: 1

**Usage**: Connect to target tables requiring audit trail

---

#### 3. EXP_DATA_CLEANSING

**Purpose**: Common data cleansing operations

**Input**: INPUT_STRING (varchar2)

**Outputs**:
- TRIMMED_STRING: Leading/trailing spaces removed
- UPPER_STRING: Uppercase conversion
- PROPER_CASE: Title case (first letter capitalized)
- REMOVE_SPECIAL_CHARS: Only alphanumeric and spaces
- STANDARDIZE_SPACES: Multiple spaces to single space

**Usage**: Connect to any text field requiring cleansing

---

#### 4. LKP_CUSTOMER_DIM

**Purpose**: Reusable customer dimension lookup

**Input**: CUSTOMER_ID

**Outputs**:
- CUSTOMER_KEY: Surrogate key
- CUSTOMER_NAME: Full name
- SEGMENT_CODE: Customer segment

**Configuration**:
- Lookup table: dim_customers
- Condition: customer_id = :LKP.customer_id AND current_flag = 'Y'
- Cache: Persistent
- Policy: Use First Value

---

#### 5. LKP_PRODUCT_DIM

**Purpose**: Reusable product dimension lookup

**Input**: PRODUCT_ID

**Outputs**:
- PRODUCT_KEY: Surrogate key
- PRODUCT_NAME: Product name
- UNIT_COST: Cost per unit
- UNIT_PRICE: Price per unit

---

#### 6. LKP_DATE_DIM

**Purpose**: Reusable date dimension lookup

**Input**: FULL_DATE

**Outputs**:
- DATE_KEY: Surrogate key (YYYYMMDD)
- YEAR: Year
- QUARTER: Quarter
- MONTH: Month
- IS_WEEKEND: Weekend flag

**Configuration**:
- Cache: Static (entire table cached)
- Condition: full_date = TRUNC(:LKP.FULL_DATE)

---

#### 7. RTR_DATA_QUALITY

**Purpose**: Route records based on data quality

**Groups**:
1. **VALID_RECORDS**: Pass all quality checks
   - Valid email format
   - Valid phone number
   - Valid birth date

2. **INVALID_EMAIL**: Email validation failed

3. **INVALID_PHONE**: Phone validation failed

4. **INVALID_DATE**: Birth date validation failed

5. **DEFAULT**: All other records

**Usage**: Connect after source qualifier to separate good/bad records

---

#### 8. AGG_ORDER_TOTALS

**Purpose**: Calculate order-level aggregates

**Group By**: ORDER_ID

**Aggregations**:
- TOTAL_LINE_AMOUNT: SUM(LINE_AMOUNT)
- TOTAL_DISCOUNT: SUM(DISCOUNT_AMOUNT)
- TOTAL_TAX: SUM(TAX_AMOUNT)
- ITEM_COUNT: COUNT(*)

**Usage**: Aggregate order line items to order header level

---

## Import Instructions

### Importing into PowerCenter Repository

1. **Open Repository Manager**
   ```
   Start → Programs → Informatica → Repository Manager
   ```

2. **Connect to Repository**
   - Repository: Your repository name
   - Username: Your username
   - Password: Your password

3. **Import Objects**
   ```
   Repository → Import Objects
   ```

4. **Select Import File**
   - Navigate to source folder
   - Select XML file to import
   - Click Open

5. **Import Options**
   - Control File: Use default
   - Conflict Resolution: Replace existing objects
   - Click OK

6. **Verify Import**
   - Navigate to folder: ETL_CUSTOMER_ANALYTICS
   - Verify all objects imported successfully
   - Check for any errors in import log

### Import Order

Import in this sequence to resolve dependencies:

1. **Transformations** (reusable_transformations.xml)
2. **Mappings** (m_*.xml files)
3. **Session Configs** (session_config.xml)
4. **Workflows** (wf_*.xml files)

---

## Configuration Steps

### 1. Database Connections

Create connections in Workflow Manager:

**Source Connection (ORA_SOURCE)**:
```
Type: Oracle
Username: source_user
Password: ********
Connect String: source_db:1521/ORCL
Code Page: UTF-8
```

**Target Connection (ORA_TARGET)**:
```
Type: Oracle
Username: target_user
Password: ********
Connect String: target_db:1521/DW
Code Page: UTF-8
```

### 2. Parameter Files

Create parameter file: `wf_customer_analytics_daily.par`

```ini
[Global]
$DBUser_Source=source_user
$DBPassword_Source=encrypted_password
$DBConnectString_Source=source_db:1521/ORCL

$DBUser_Target=target_user
$DBPassword_Target=encrypted_password
$DBConnectString_Target=target_db:1521/DW

[wf_customer_analytics_daily]
$$BATCH_ID=0
$$START_DATE=2024-01-01
$$END_DATE=2024-01-31
$$ERROR_THRESHOLD=5

[wf_customer_analytics_daily.s_load_stg_customers]
$PMSuccessRowsDir=/informatica/success
$PMBadFileDir=/informatica/badfiles
```

### 3. Email Configuration

Configure email in Workflow Manager:

```
Tools → Email Configuration
SMTP Server: smtp.company.com
Port: 25
From Address: informatica@company.com
```

---

## Execution

### Manual Execution

1. **Open Workflow Monitor**
2. **Navigate to workflow**: wf_customer_analytics_daily
3. **Right-click → Start Workflow**
4. **Monitor execution** in real-time
5. **Check session logs** for details

### Scheduled Execution

Workflow is configured to run daily at 2:00 AM automatically.

To modify schedule:
1. Open Workflow Manager
2. Edit workflow
3. Modify Scheduler task
4. Save and validate

### Command Line Execution

```bash
pmcmd startworkflow \
  -sv IntegrationService \
  -d Domain \
  -u username \
  -p password \
  -f ETL_CUSTOMER_ANALYTICS \
  -w wf_customer_analytics_daily \
  -paramfile /path/to/wf_customer_analytics_daily.par
```

---

## Monitoring & Troubleshooting

### Check Workflow Status

```sql
SELECT 
    workflow_name,
    workflow_run_id,
    start_time,
    end_time,
    workflow_run_status
FROM REP_WFLOW_RUN
WHERE workflow_name = 'wf_customer_analytics_daily'
ORDER BY start_time DESC;
```

### Check Session Status

```sql
SELECT 
    session_name,
    start_time,
    end_time,
    rows_read,
    rows_written,
    rows_rejected,
    session_status
FROM REP_SESS_LOG
WHERE workflow_run_id = <workflow_run_id>
ORDER BY start_time;
```

### Common Issues

**Issue**: Lookup cache file not found
```
Solution: 
- Check cache directory permissions
- Verify cache file name prefix
- Clear old cache files
```

**Issue**: Connection timeout
```
Solution:
- Verify database is accessible
- Check connection string
- Test connection in Workflow Manager
```

**Issue**: Out of memory
```
Solution:
- Increase DTM buffer size
- Enable partitioning
- Reduce commit interval
- Use incremental loads
```

---

## Best Practices

1. **Always use parameter files** for environment-specific values
2. **Enable persistent cache** for static lookups (date dimension)
3. **Use bulk mode** for large fact table loads
4. **Partition large mappings** for parallel processing
5. **Monitor session logs** regularly
6. **Archive old session logs** to save space
7. **Test in development** before promoting to production
8. **Document custom SQL** in source qualifiers
9. **Use reusable transformations** to maintain consistency
10. **Implement error handling** in all workflows

---

## Support

For issues or questions:
- Email: etl_team@company.com
- Documentation: /informatica/docs
- Log Location: /informatica/logs
