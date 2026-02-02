# Quick Start Guide - Informatica ETL Project

## Project Location

All Informatica scripts are located in:
```
informatica-etl-project/source/
```

## What's Included

### 📁 Mappings (`/mappings/`)
- **m_customer_dimension_scd2.xml** - Customer dimension with SCD Type 2
- **m_fact_orders_load.xml** - Fact orders table load with lookups

### 📁 Workflows (`/workflows/`)
- **wf_customer_analytics_daily.xml** - Complete daily ETL workflow
  - Scheduled to run daily at 2:00 AM
  - Includes data validation, cleansing, and loading
  - Calls PL/SQL stored procedures for complex logic

### 📁 Sessions (`/sessions/`)
- **session_config.xml** - Reusable session configurations
  - default_session_config
  - high_performance_config
  - data_quality_config
  - incremental_load_config

### 📁 Transformations (`/transformations/`)
- **reusable_transformations.xml** - Common transformations
  - Date calculations
  - Audit columns
  - Data cleansing
  - Dimension lookups (Customer, Product, Date)
  - Data quality router
  - Order aggregations

### 📁 PL/SQL (`/plsql/`)
Oracle stored procedures for complex business logic:
- sp_calculate_customer_metrics.sql
- sp_aggregate_product_sales.sql
- sp_validate_customer_data.sql
- sp_cleanse_address_data.sql
- sp_check_referential_integrity.sql
- fn_get_customer_segment.sql
- fn_calculate_risk_score.sql

### 📁 DDL (`/ddl/`)
- **create_tables.sql** - All database table definitions

### 📁 Documentation (`/documentation/`)
- **INFORMATICA_SCRIPTS_GUIDE.md** - Comprehensive guide

## Quick Setup

### 1. Install Database Objects
```bash
# Connect to Oracle
sqlplus username/password@database

# Create tables
@source/ddl/create_tables.sql

# Install PL/SQL
cd source/plsql
@install_all_procedures.sql
```

### 2. Import Informatica Objects

**Import Order:**
1. Transformations → `reusable_transformations.xml`
2. Mappings → `m_*.xml`
3. Session Configs → `session_config.xml`
4. Workflows → `wf_*.xml`

**Steps:**
```
Repository Manager → Repository → Import Objects
Select XML file → Import
```

### 3. Configure Connections

Create two Oracle connections:
- **ORA_SOURCE** - Source database
- **ORA_TARGET** - Target data warehouse

### 4. Run Workflow

```
Workflow Monitor → wf_customer_analytics_daily → Start Workflow
```

## Workflow Execution Flow

```
1. Generate Batch ID
   ↓
2. Load Staging Tables (Customers, Orders)
   ↓
3. Data Quality Validation (PL/SQL: sp_validate_customer_data)
   ↓
4. Data Cleansing (PL/SQL: sp_cleanse_address_data)
   ↓
5. Referential Integrity Check (PL/SQL: sp_check_referential_integrity)
   ↓
6. Load Dimensions (SCD Type 2)
   ↓
7. Load Facts (with dimension lookups)
   ↓
8. Calculate Metrics (PL/SQL: sp_calculate_customer_metrics)
   ↓
9. Aggregate Sales (PL/SQL: sp_aggregate_product_sales)
   ↓
10. Send Email Notification
```

## Key Features

### Informatica Mappings
✅ SCD Type 2 implementation for customer dimension  
✅ Dimension lookups with persistent caching  
✅ Aggregations and calculations  
✅ Data quality filtering  
✅ Surrogate key generation  

### PL/SQL Integration
✅ Complex business logic in stored procedures  
✅ Batch processing with configurable commit frequency  
✅ Comprehensive error handling and logging  
✅ Data quality validation (6 different checks)  
✅ Address standardization and cleansing  
✅ Customer segmentation (RFM analysis)  
✅ Risk scoring algorithms  

### Workflow Orchestration
✅ Complete end-to-end ETL process  
✅ Pre-SQL and Post-SQL for PL/SQL calls  
✅ Decision tasks for conditional routing  
✅ Email notifications (success/failure)  
✅ Scheduled execution (daily at 2:00 AM)  
✅ Error handling and recovery  

## File Locations

```
informatica-etl-project/
├── README.md                           # Main documentation
├── QUICK_START.md                      # This file
└── source/
    ├── mappings/                       # Informatica mappings
    │   ├── m_customer_dimension_scd2.xml
    │   └── m_fact_orders_load.xml
    ├── workflows/                      # Informatica workflows
    │   └── wf_customer_analytics_daily.xml
    ├── sessions/                       # Session configurations
    │   └── session_config.xml
    ├── transformations/                # Reusable transformations
    │   └── reusable_transformations.xml
    ├── plsql/                          # Oracle stored procedures
    │   ├── sp_calculate_customer_metrics.sql
    │   ├── sp_aggregate_product_sales.sql
    │   ├── sp_validate_customer_data.sql
    │   ├── sp_cleanse_address_data.sql
    │   ├── sp_check_referential_integrity.sql
    │   ├── fn_get_customer_segment.sql
    │   ├── fn_calculate_risk_score.sql
    │   └── install_all_procedures.sql
    ├── ddl/                            # Database DDL
    │   └── create_tables.sql
    └── documentation/                  # Detailed documentation
        └── INFORMATICA_SCRIPTS_GUIDE.md
```

## Command Line Execution

```bash
# Start workflow
pmcmd startworkflow \
  -sv IntegrationService \
  -d Domain \
  -u username \
  -p password \
  -f ETL_CUSTOMER_ANALYTICS \
  -w wf_customer_analytics_daily

# Check workflow status
pmcmd getworkflowdetails \
  -sv IntegrationService \
  -d Domain \
  -u username \
  -p password \
  -f ETL_CUSTOMER_ANALYTICS \
  -w wf_customer_analytics_daily
```

## Monitoring

### Check Workflow Status
```sql
SELECT workflow_name, start_time, end_time, workflow_run_status
FROM REP_WFLOW_RUN
WHERE workflow_name = 'wf_customer_analytics_daily'
ORDER BY start_time DESC;
```

### Check ETL Errors
```sql
SELECT error_date, process_name, error_message
FROM etl_error_log
WHERE error_date >= TRUNC(SYSDATE)
ORDER BY error_date DESC;
```

### Check Data Quality Issues
```sql
SELECT table_name, error_type, COUNT(*) as error_count
FROM dq_validation_errors
WHERE batch_id = <batch_id>
GROUP BY table_name, error_type;
```

## Support

- **Main Documentation**: `README.md`
- **Detailed Guide**: `source/documentation/INFORMATICA_SCRIPTS_GUIDE.md`
- **PL/SQL Usage**: See README.md for stored procedure examples

## Next Steps

1. Review `README.md` for comprehensive documentation
2. Check `source/documentation/INFORMATICA_SCRIPTS_GUIDE.md` for detailed Informatica guide
3. Test individual mappings before running full workflow
4. Configure email notifications
5. Set up monitoring and alerting
6. Schedule workflow for production

---

**Note**: All Informatica scripts are in XML format and can be imported directly into PowerCenter Repository Manager.
