# Customer Analytics ETL Migration Guide

## Overview

This document describes the migration from Informatica PowerCenter ETL workflows with Oracle stored procedures to Apache Spark (PySpark) jobs running on Amazon EMR.

**Migration Date:** February 2, 2026  
**Source System:** Informatica PowerCenter 12.5 + Oracle Database  
**Target System:** Apache Spark 3.x on Amazon EMR 6.15.0  

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Component Mapping](#component-mapping)
3. [Data Type Mapping](#data-type-mapping)
4. [Transformation Mapping](#transformation-mapping)
5. [Deployment Guide](#deployment-guide)
6. [Testing and Validation](#testing-and-validation)
7. [Troubleshooting](#troubleshooting)

---

## Architecture Overview

### Source Architecture (Informatica + Oracle)

```
┌─────────────────────────────────────────────────────────────┐
│                    Informatica PowerCenter                  │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  wf_customer_analytics_daily.xml                     │  │
│  │  ├── s_generate_batch_id                             │  │
│  │  ├── s_load_stg_customers                            │  │
│  │  ├── s_validate_customer_data (calls SP)             │  │
│  │  ├── s_cleanse_address_data (calls SP)               │  │
│  │  ├── s_load_stg_orders                               │  │
│  │  ├── s_load_dim_customers (SCD Type 2)               │  │
│  │  ├── s_load_fact_orders                              │  │
│  │  ├── s_calculate_metrics (calls SP)                  │  │
│  │  └── s_aggregate_sales (calls SP)                    │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                     Oracle Database                         │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Stored Procedures & Functions                       │  │
│  │  ├── sp_validate_customer_data                       │  │
│  │  ├── sp_cleanse_address_data                         │  │
│  │  ├── sp_calculate_customer_metrics                   │  │
│  │  ├── sp_aggregate_product_sales                      │  │
│  │  ├── sp_check_referential_integrity                  │  │
│  │  ├── fn_calculate_risk_score                         │  │
│  │  └── fn_get_customer_segment                         │  │
│  └──────────────────────────────────────────────────────┘  │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Tables                                               │  │
│  │  ├── stg_customers, stg_orders, stg_order_items     │  │
│  │  ├── dim_customers, dim_products, dim_date          │  │
│  │  ├── fact_orders, fact_order_items                  │  │
│  │  └── stg_customer_metrics, fact_product_sales       │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

### Target Architecture (PySpark on EMR)

```
┌─────────────────────────────────────────────────────────────┐
│                      Amazon S3                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Input Data (Parquet)                                │  │
│  │  s3://customer-analytics-data/staging/               │  │
│  │  ├── customers/*.parquet                             │  │
│  │  ├── orders/*.parquet                                │  │
│  │  └── order_items/*.parquet                           │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                     Amazon EMR                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  PySpark Job: customer_analytics_etl.py              │  │
│  │  ├── generate_batch_id()                             │  │
│  │  ├── load_staging_customers()                        │  │
│  │  ├── validate_customer_data()                        │  │
│  │  ├── cleanse_address_data()                          │  │
│  │  ├── load_staging_orders()                           │  │
│  │  ├── check_referential_integrity()                   │  │
│  │  ├── load_dim_customers_scd2()                       │  │
│  │  ├── load_fact_orders()                              │  │
│  │  ├── calculate_customer_metrics()                    │  │
│  │  ├── aggregate_product_sales()                       │  │
│  │  ├── calculate_risk_score_udf()                      │  │
│  │  └── get_customer_segment_udf()                      │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                      Amazon S3                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Output Data (Parquet)                               │  │
│  │  s3://customer-analytics-data/warehouse/             │  │
│  │  ├── dim_customers/*.parquet                         │  │
│  │  ├── fact_orders/*.parquet                           │  │
│  │  ├── customer_metrics/*.parquet                      │  │
│  │  └── product_sales/*.parquet                         │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

---

## Component Mapping

### Workflow Components

| Informatica Component | PySpark Equivalent | Notes |
|----------------------|-------------------|-------|
| `wf_customer_analytics_daily.xml` | `customer_analytics_etl.py` main() | Complete workflow orchestration |
| Workflow Variables ($$BATCH_ID, $$START_DATE) | argparse arguments | Command-line parameters |
| Session: s_generate_batch_id | Function: generate_batch_id() | Timestamp-based batch ID |
| Session: s_load_stg_customers | Function: load_staging_customers() | spark.read.parquet() from S3 |
| Session: s_validate_customer_data | Function: validate_customer_data() | DataFrame filters + validation logic |
| Session: s_cleanse_address_data | Function: cleanse_address_data() | Column expressions with regexp_replace |
| Session: s_load_stg_orders | Function: load_staging_orders() | spark.read.parquet() from S3 |
| Session: s_load_dim_customers | Function: load_dim_customers_scd2() | SCD Type 2 with window functions |
| Session: s_load_fact_orders | Function: load_fact_orders() | Joins + aggregations |
| Session: s_calculate_metrics | Function: calculate_customer_metrics() | groupBy + agg + window functions |
| Session: s_aggregate_sales | Function: aggregate_product_sales() | groupBy + agg |
| Decision Task | if/else logic in Python | Conditional execution |
| Email Task | Python logging | Log-based notification (CloudWatch) |

### Stored Procedures and Functions

| Oracle Component | PySpark Equivalent | Implementation Details |
|-----------------|-------------------|----------------------|
| `sp_validate_customer_data` | `validate_customer_data()` | DataFrame filters, regex validations, null checks |
| `sp_cleanse_address_data` | `cleanse_address_data()` | withColumn(), regexp_replace(), trim(), upper() |
| `sp_calculate_customer_metrics` | `calculate_customer_metrics()` | groupBy().agg(), Window functions for analytics |
| `sp_aggregate_product_sales` | `aggregate_product_sales()` | groupBy().agg() with sum, avg, count |
| `sp_check_referential_integrity` | `check_referential_integrity()` | left_anti join to find orphan records |
| `fn_calculate_risk_score` | `calculate_risk_score_udf()` | PySpark UDF or when().otherwise() |
| `fn_get_customer_segment` | `get_customer_segment_udf()` | PySpark UDF or when().otherwise() |

### Informatica Transformations

| Informatica Transformation | PySpark Equivalent | Example |
|---------------------------|-------------------|---------|
| Source Qualifier | spark.read.parquet() | `df = spark.read.parquet(s3_path)` |
| Expression | withColumn(), select() | `df.withColumn('full_name', concat(col('first_name'), col('last_name')))` |
| Filter | filter(), where() | `df.filter(col('status') == 'ACTIVE')` |
| Aggregator | groupBy().agg() | `df.groupBy('customer_id').agg(sum('amount'))` |
| Joiner | join() | `df1.join(df2, on='customer_id', how='inner')` |
| Lookup | join() with broadcast | `df.join(broadcast(lookup_df), on='key', how='left')` |
| Router | Multiple filter() branches | `active = df.filter(...); inactive = df.filter(...)` |
| Sorter | orderBy() | `df.orderBy('order_date', 'customer_id')` |
| Union | union(), unionAll() | `df1.union(df2)` |
| Rank | Window.partitionBy().orderBy() + rank() | Window functions |
| Update Strategy (SCD Type 2) | Window functions + union | Identify changes, expire old, insert new |

---

## Data Type Mapping

### Oracle to Spark Data Types

| Oracle Type | Spark Type | Notes |
|------------|-----------|-------|
| `NUMBER(n)` where n ≤ 10 | `IntegerType` or `LongType` | Use LongType for customer_id, order_id |
| `NUMBER(n)` where n > 10 | `LongType` or `DecimalType(n, 0)` | Use LongType for IDs |
| `NUMBER(n, m)` | `DecimalType(n, m)` | Preserves precision (e.g., amounts, prices) |
| `NUMBER` (no precision) | `DecimalType(38, 10)` or `DoubleType` | Default precision |
| `VARCHAR2(n)` | `StringType` | No length constraint in Spark |
| `CHAR(n)` | `StringType` | Consider trimming fixed-length strings |
| `DATE` | `DateType` or `TimestampType` | Oracle DATE includes time; use TimestampType if time needed |
| `TIMESTAMP` | `TimestampType` | Direct mapping |
| `CLOB` | `StringType` | Large text |
| `BLOB` | `BinaryType` | Binary data |

### Schema Examples

**Oracle Table:**
```sql
CREATE TABLE stg_customers (
    customer_id         NUMBER(10) PRIMARY KEY,
    first_name          VARCHAR2(100),
    email               VARCHAR2(200),
    order_amount        NUMBER(15,2),
    birth_date          DATE,
    created_date        DATE DEFAULT SYSDATE
);
```

**PySpark Schema:**
```python
from pyspark.sql.types import StructType, StructField, LongType, StringType, DecimalType, DateType

schema = StructType([
    StructField('customer_id', LongType(), False),
    StructField('first_name', StringType(), True),
    StructField('email', StringType(), True),
    StructField('order_amount', DecimalType(15, 2), True),
    StructField('birth_date', DateType(), True),
    StructField('created_date', DateType(), True)
])
```

---

## Transformation Mapping

### Oracle Functions to Spark SQL Functions

| Oracle Function | Spark Function | Example |
|----------------|---------------|---------|
| `NVL(col, default)` | `coalesce(col, default)` | `coalesce(col('email'), lit('unknown'))` |
| `NVL2(col, if_not_null, if_null)` | `when(col.isNotNull(), ...).otherwise(...)` | `when(col('email').isNotNull(), col('email')).otherwise(lit('N/A'))` |
| `TRUNC(date)` | `date_trunc('day', date)` or `to_date(date)` | `to_date(col('order_date'))` |
| `TO_CHAR(date, format)` | `date_format(date, format)` | `date_format(col('order_date'), 'yyyy-MM-dd')` |
| `TO_DATE(string, format)` | `to_date(string, format)` | `to_date(col('date_str'), 'yyyy-MM-dd')` |
| `SUBSTR(string, start, length)` | `substring(string, start, length)` | `substring(col('phone'), 1, 3)` |
| `LENGTH(string)` | `length(string)` | `length(col('email'))` |
| `UPPER(string)` | `upper(string)` | `upper(col('state'))` |
| `LOWER(string)` | `lower(string)` | `lower(col('email'))` |
| `TRIM(string)` | `trim(string)` | `trim(col('first_name'))` |
| `REGEXP_REPLACE(string, pattern, replacement)` | `regexp_replace(string, pattern, replacement)` | `regexp_replace(col('phone'), '[^0-9]', '')` |
| `REGEXP_LIKE(string, pattern)` | `rlike(string, pattern)` or `col.rlike(pattern)` | `col('email').rlike('^[A-Za-z0-9._%+-]+@.*')` |
| `CASE WHEN ... THEN ... END` | `when(...).when(...).otherwise(...)` | `when(col('age') < 18, 'Minor').otherwise('Adult')` |
| `DECODE(expr, search, result, ...)` | `when(...).when(...).otherwise(...)` | Same as CASE WHEN |
| `ROW_NUMBER() OVER (...)` | `row_number().over(Window.partitionBy(...).orderBy(...))` | Window functions |
| `RANK() OVER (...)` | `rank().over(Window.partitionBy(...).orderBy(...))` | Window functions |
| `LAG(col) OVER (...)` | `lag(col).over(Window.partitionBy(...).orderBy(...))` | Window functions |
| `LEAD(col) OVER (...)` | `lead(col).over(Window.partitionBy(...).orderBy(...))` | Window functions |
| `SUM(col) OVER (...)` | `sum(col).over(Window.partitionBy(...).orderBy(...))` | Window aggregations |
| `COUNT(*) OVER (...)` | `count('*').over(Window.partitionBy(...).orderBy(...))` | Window aggregations |
| `MONTHS_BETWEEN(date1, date2)` | `months_between(date1, date2)` | `months_between(current_date(), col('birth_date'))` |
| `ADD_MONTHS(date, n)` | `add_months(date, n)` | `add_months(col('order_date'), 1)` |
| `SYSDATE` | `current_date()` or `current_timestamp()` | `current_date()` |

### Complex Transformation Examples

#### Example 1: Email Validation (Oracle Stored Procedure → PySpark)

**Oracle (sp_validate_customer_data):**
```sql
INSERT INTO dq_validation_errors (...)
SELECT ...
FROM stg_customers
WHERE email IS NOT NULL
AND NOT REGEXP_LIKE(email, '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}$');
```

**PySpark:**
```python
from pyspark.sql.functions import col, regexp_extract

# Define email validation regex
email_pattern = r'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}$'

# Filter invalid emails
invalid_emails = df.filter(
    col('email').isNotNull() &
    ~col('email').rlike(email_pattern)
)

# Log validation errors
for row in invalid_emails.collect():
    log_validation_error(
        'INVALID_FORMAT',
        'STG_CUSTOMERS',
        'EMAIL',
        row['customer_id'],
        f'Invalid email format: {row["email"]}'
    )
```

#### Example 2: Address Cleansing (Oracle Stored Procedure → PySpark)

**Oracle (sp_cleanse_address_data):**
```sql
UPDATE stg_customers
SET address_line1 = TRIM(UPPER(REGEXP_REPLACE(address_line1, '\s+', ' '))),
    city = TRIM(UPPER(city)),
    state = UPPER(state)
WHERE batch_id = p_batch_id;
```

**PySpark:**
```python
from pyspark.sql.functions import trim, upper, regexp_replace

df_cleansed = df.withColumn(
    'address_line1',
    trim(upper(regexp_replace(col('address_line1'), r'\s+', ' ')))
).withColumn(
    'city',
    trim(upper(col('city')))
).withColumn(
    'state',
    upper(col('state'))
)
```

#### Example 3: SCD Type 2 Customer Dimension (Informatica Mapping → PySpark)

**Informatica (m_customer_dimension_scd2):**
- Lookup current dimension records
- Filter transformation to identify changes
- Update Strategy: flag=1 (insert new), flag=2 (update existing)
- Target: dim_customers

**PySpark:**
```python
from pyspark.sql import Window
from pyspark.sql.functions import row_number, when, col, lit, current_date

# Read existing dimension
dim_existing = spark.read.parquet('s3://bucket/warehouse/dim_customers/')

# Read staging data
staging = spark.read.parquet('s3://bucket/staging/customers/')

# Identify changes (simplified logic)
changes = staging.join(
    dim_existing.filter(col('current_flag') == 'Y'),
    on='customer_id',
    how='left'
).filter(
    # Changed records
    (col('staging.email') != col('dim.email')) |
    (col('staging.phone') != col('dim.phone')) |
    # New records
    col('dim.customer_id').isNull()
)

# Expire old records
expired = dim_existing.filter(
    col('customer_id').isin([r['customer_id'] for r in changes.select('customer_id').collect()])
).withColumn('current_flag', lit('N')) \
 .withColumn('expiry_date', current_date())

# Create new records
window_spec = Window.orderBy(col('customer_id'))
new_records = changes.withColumn(
    'customer_key',
    row_number().over(window_spec) + max_existing_key
).withColumn('effective_date', current_date()) \
 .withColumn('expiry_date', lit(None)) \
 .withColumn('current_flag', lit('Y'))

# Union and write
final_dim = dim_existing.union(expired).union(new_records)
final_dim.write.mode('overwrite').partitionBy('effective_date').parquet('s3://bucket/warehouse/dim_customers/')
```

---

## Deployment Guide

### Prerequisites

1. **AWS Account** with appropriate permissions
2. **Amazon EMR** cluster (EMR 6.15.0 or later)
3. **Amazon S3** buckets:
   - Scripts bucket: `customer-analytics-scripts`
   - Data bucket: `customer-analytics-data`
   - Logs bucket: `customer-analytics-logs`
4. **IAM Roles**:
   - EMR service role: `EMR_DefaultRole`
   - EMR EC2 instance profile: `EMR_EC2_DefaultRole`
5. **Source data** migrated to S3 in Parquet format

### Step 1: Prepare S3 Buckets

```bash
# Create S3 buckets
aws s3 mb s3://customer-analytics-scripts
aws s3 mb s3://customer-analytics-data
aws s3 mb s3://customer-analytics-logs

# Create folder structure
aws s3api put-object --bucket customer-analytics-data --key staging/customers/
aws s3api put-object --bucket customer-analytics-data --key staging/orders/
aws s3api put-object --bucket customer-analytics-data --key warehouse/dim_customers/
aws s3api put-object --bucket customer-analytics-data --key warehouse/fact_orders/
```

### Step 2: Upload PySpark Job and Configuration

```bash
# Navigate to project directory
cd /path/to/informatica-etl-project/source

# Upload PySpark job
aws s3 cp pyspark_jobs/customer_analytics_etl.py \
    s3://customer-analytics-scripts/pyspark_jobs/

# Upload configuration files
aws s3 cp config/schema_mappings.json \
    s3://customer-analytics-scripts/config/
aws s3 cp config/emr_config.json \
    s3://customer-analytics-scripts/config/
```

### Step 3: Create EMR Cluster (Option A - On-Demand)

```bash
# Create EMR cluster
aws emr create-cluster \
    --name "customer-analytics-etl-cluster" \
    --release-label emr-6.15.0 \
    --applications Name=Spark Name=Hadoop Name=Hive \
    --instance-type m5.xlarge \
    --instance-count 3 \
    --use-default-roles \
    --log-uri s3://customer-analytics-logs/emr/ \
    --enable-debugging \
    --region us-east-1
```

### Step 4: Submit Spark Job

**Using the provided script:**
```bash
cd scripts
./submit_emr_job.sh \
    --cluster-id j-XXXXXXXXXXXXX \
    --start-date 2026-02-01 \
    --end-date 2026-02-02 \
    --error-threshold 5.0
```

**Manual submission:**
```bash
aws emr add-steps \
    --cluster-id j-XXXXXXXXXXXXX \
    --steps Type=Spark,Name="Customer Analytics ETL",ActionOnFailure=CONTINUE,Args=[--deploy-mode,cluster,--master,yarn,--executor-memory,4G,--driver-memory,2G,--num-executors,5,s3://customer-analytics-scripts/pyspark_jobs/customer_analytics_etl.py,--start-date,2026-02-01,--end-date,2026-02-02,--s3-input-path,s3://customer-analytics-data/staging/,--s3-output-path,s3://customer-analytics-data/warehouse/]
```

### Step 5: Monitor Job Execution

```bash
# Check step status
aws emr describe-step \
    --cluster-id j-XXXXXXXXXXXXX \
    --step-id s-XXXXXXXXXXXXX

# View logs
aws s3 ls s3://customer-analytics-logs/emr/j-XXXXXXXXXXXXX/steps/s-XXXXXXXXXXXXX/
```

---

## Testing and Validation

### Unit Testing (Local Development)

```python
# Test individual functions
from customer_analytics_etl import validate_customer_data

# Create test DataFrame
test_data = [
    (1, 'john.doe@email.com', '1234567890'),
    (2, 'invalid-email', '555-1234'),
    (3, None, '9876543210')
]
test_df = spark.createDataFrame(test_data, ['customer_id', 'email', 'phone'])

# Run validation
result = validate_customer_data(test_df, batch_id=1)
print(f"Validation errors: {result['error_count']}")
```

### Integration Testing

1. **Prepare sample data** in S3 staging location
2. **Run PySpark job** with test parameters
3. **Verify output** in S3 warehouse location
4. **Compare results** with original Oracle/Informatica output

### Validation Checklist

- [ ] All source parquet files readable from S3
- [ ] Schema matches expected structure
- [ ] Data quality validations execute correctly
- [ ] SCD Type 2 logic preserves history
- [ ] Fact tables have correct foreign key relationships
- [ ] Aggregations match expected results
- [ ] Performance meets SLA requirements
- [ ] Error handling works for edge cases
- [ ] Logs are written to CloudWatch
- [ ] Output parquet files have correct partitioning

---

## Troubleshooting

### Common Issues

#### Issue 1: S3 Access Denied

**Symptom:** `AccessDeniedException` when reading/writing to S3

**Solution:**
- Verify IAM role attached to EMR cluster has S3 permissions
- Check bucket policies allow EMR cluster access
- Ensure correct S3 paths in configuration

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::customer-analytics-*",
        "arn:aws:s3:::customer-analytics-*/*"
      ]
    }
  ]
}
```

#### Issue 2: Out of Memory Errors

**Symptom:** `OutOfMemoryError` or `Container killed by YARN`

**Solution:**
- Increase executor memory: `--executor-memory 8G`
- Increase driver memory: `--driver-memory 4G`
- Reduce partition size or increase number of partitions
- Enable dynamic allocation
- Use broadcast joins for small dimension tables

#### Issue 3: Schema Mismatch

**Symptom:** `AnalysisException: cannot resolve column` or type casting errors

**Solution:**
- Verify schema in schema_mappings.json matches actual parquet files
- Use explicit schema when reading parquet: `spark.read.schema(schema).parquet(path)`
- Check for null values in non-nullable columns

#### Issue 4: Performance Issues

**Symptom:** Job takes too long to complete

**Solution:**
- Partition data appropriately (by date, customer_id, etc.)
- Use broadcast joins for small lookup tables
- Enable adaptive query execution (already configured)
- Increase cluster resources (more executors, larger instances)
- Use columnar compression (snappy, already configured)
- Cache frequently accessed DataFrames: `df.cache()`

### Logging and Debugging

**View PySpark logs:**
```bash
# Application logs
aws s3 cp s3://customer-analytics-logs/emr/j-XXXXX/steps/s-XXXXX/stderr.gz - | gunzip

# Driver logs
aws s3 cp s3://customer-analytics-logs/emr/j-XXXXX/containers/.../stdout.gz - | gunzip
```

**Enable verbose logging in PySpark:**
```python
# In customer_analytics_etl.py
import logging
logging.basicConfig(level=logging.DEBUG)
spark.sparkContext.setLogLevel('DEBUG')
```

---

## Contact and Support

For questions or issues:
- **Email:** etl-team@company.com
- **Documentation:** Internal Wiki
- **Issue Tracker:** JIRA Project ETL

---

**Document Version:** 1.0  
**Last Updated:** February 2, 2026  
**Author:** AWS Transform CLI
