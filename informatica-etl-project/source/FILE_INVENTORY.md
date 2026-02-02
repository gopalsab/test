# File Inventory - Informatica ETL Project

## Complete File List

### 📋 Documentation Files (Root)
| File | Description |
|------|-------------|
| README.md | Main project documentation with PL/SQL usage examples |
| QUICK_START.md | Quick setup and execution guide |
| FILE_INVENTORY.md | This file - complete inventory |

### 📁 Informatica Mappings (`source/mappings/`)
| File | Type | Purpose |
|------|------|---------|
| m_customer_dimension_scd2.xml | Mapping | Customer dimension load with SCD Type 2 logic |
| m_fact_orders_load.xml | Mapping | Fact orders table load with dimension lookups |

**Total Mappings: 2**

### 📁 Informatica Workflows (`source/workflows/`)
| File | Type | Purpose |
|------|------|---------|
| wf_customer_analytics_daily.xml | Workflow | Complete daily ETL orchestration with 13 tasks |

**Total Workflows: 1**

### 📁 Informatica Sessions (`source/sessions/`)
| File | Type | Purpose |
|------|------|---------|
| session_config.xml | Config | 4 reusable session configurations |

**Configurations Included:**
- default_session_config
- high_performance_config
- data_quality_config
- incremental_load_config

### 📁 Informatica Transformations (`source/transformations/`)
| File | Type | Purpose |
|------|------|---------|
| reusable_transformations.xml | Transformations | 8 reusable transformations |

**Transformations Included:**
1. EXP_DATE_CALCULATIONS - Date calculations
2. EXP_AUDIT_COLUMNS - Audit column population
3. EXP_DATA_CLEANSING - Data cleansing operations
4. LKP_CUSTOMER_DIM - Customer dimension lookup
5. LKP_PRODUCT_DIM - Product dimension lookup
6. LKP_DATE_DIM - Date dimension lookup
7. RTR_DATA_QUALITY - Data quality router
8. AGG_ORDER_TOTALS - Order aggregations

### 📁 PL/SQL Stored Procedures (`source/plsql/`)
| File | Type | Purpose |
|------|------|---------|
| sp_calculate_customer_metrics.sql | Procedure | Calculate customer analytics (RFM, risk, segment) |
| sp_aggregate_product_sales.sql | Procedure | Aggregate product sales by period |
| sp_validate_customer_data.sql | Procedure | 6 data quality validation checks |
| sp_cleanse_address_data.sql | Procedure | Address standardization and cleansing |
| sp_check_referential_integrity.sql | Procedure | Foreign key validation |
| fn_get_customer_segment.sql | Function | Customer segmentation logic |
| fn_calculate_risk_score.sql | Function | Credit risk scoring algorithm |
| install_all_procedures.sql | Script | Installation script for all PL/SQL objects |
| pkg_customer_analytics.sql | Package | Original package (for reference) |
| pkg_data_quality.sql | Package | Original package (for reference) |

**Total PL/SQL Files: 10**
- **Active Procedures: 5**
- **Active Functions: 2**
- **Installation Scripts: 1**
- **Reference Packages: 2** (converted to procedures)

### 📁 Database DDL (`source/ddl/`)
| File | Type | Purpose |
|------|------|---------|
| create_tables.sql | DDL | Complete database schema creation |

**Tables Created:**
- **Staging Tables (3)**: stg_customers, stg_orders, stg_order_items
- **Dimension Tables (3)**: dim_customers, dim_products, dim_date
- **Fact Tables (2)**: fact_orders, fact_order_items
- **Aggregate Tables (2)**: stg_customer_metrics, fact_product_sales
- **Control Tables (3)**: etl_batch_control, dq_validation_errors, etl_error_log
- **Reference Tables (5)**: customers, orders, order_items, products, payment_history
- **Sequences (5)**: For surrogate key generation

**Total Tables: 18**

### 📁 Documentation (`source/documentation/`)
| File | Type | Purpose |
|------|------|---------|
| INFORMATICA_SCRIPTS_GUIDE.md | Guide | Comprehensive Informatica documentation |

## File Statistics

### By Type
```
XML Files (Informatica):  5
SQL Files (PL/SQL):      10
Markdown Files (Docs):    4
─────────────────────────────
Total Files:             19
```

### By Category
```
Informatica Scripts:      5 files
  - Mappings:            2
  - Workflows:           1
  - Sessions:            1
  - Transformations:     1

PL/SQL Scripts:          10 files
  - Stored Procedures:   5
  - Functions:           2
  - Installation:        1
  - Reference Packages:  2

Database DDL:             1 file

Documentation:            4 files
```

## Lines of Code

### Informatica XML
- m_customer_dimension_scd2.xml: ~200 lines
- m_fact_orders_load.xml: ~250 lines
- wf_customer_analytics_daily.xml: ~350 lines
- session_config.xml: ~150 lines
- reusable_transformations.xml: ~400 lines
**Total: ~1,350 lines**

### PL/SQL
- sp_calculate_customer_metrics.sql: ~250 lines
- sp_aggregate_product_sales.sql: ~200 lines
- sp_validate_customer_data.sql: ~300 lines
- sp_cleanse_address_data.sql: ~250 lines
- sp_check_referential_integrity.sql: ~200 lines
- fn_get_customer_segment.sql: ~60 lines
- fn_calculate_risk_score.sql: ~80 lines
- install_all_procedures.sql: ~100 lines
**Total: ~1,440 lines**

### DDL
- create_tables.sql: ~450 lines

### Documentation
- README.md: ~800 lines
- QUICK_START.md: ~250 lines
- INFORMATICA_SCRIPTS_GUIDE.md: ~1,000 lines
- FILE_INVENTORY.md: This file
**Total: ~2,050 lines**

**Grand Total: ~5,290 lines of code and documentation**

## Key Features by File

### Informatica Mappings

#### m_customer_dimension_scd2.xml
✅ SCD Type 2 implementation  
✅ Lookup existing customers  
✅ Router for new/changed/unchanged records  
✅ Sequence generator for surrogate keys  
✅ Update strategy for inserts and updates  
✅ Expression for calculated fields (age, age_group, full_name)  

#### m_fact_orders_load.xml
✅ Customer dimension lookup  
✅ Date dimension lookup  
✅ Order totals aggregation  
✅ Calculated shipping and totals  
✅ Data quality filtering  
✅ Surrogate key generation  

### Informatica Workflow

#### wf_customer_analytics_daily.xml
✅ 13 orchestrated tasks  
✅ Batch ID generation  
✅ Data validation with PL/SQL  
✅ Data cleansing with PL/SQL  
✅ Referential integrity checks  
✅ Dimension and fact loading  
✅ Customer metrics calculation  
✅ Product sales aggregation  
✅ Email notifications  
✅ Decision-based routing  
✅ Scheduled execution (daily 2:00 AM)  

### PL/SQL Procedures

#### sp_calculate_customer_metrics.sql
✅ Batch processing (configurable batch size)  
✅ RFM analysis (Recency, Frequency, Monetary)  
✅ Customer segmentation (6 segments)  
✅ Risk score calculation  
✅ Lifetime value metrics  
✅ Error handling and logging  
✅ Commit frequency control  
✅ OUT parameters for status tracking  

#### sp_validate_customer_data.sql
✅ Email format validation (regex)  
✅ Phone number validation  
✅ Mandatory field checks  
✅ Duplicate detection  
✅ Date range validation  
✅ State code validation  
✅ Error threshold checking  
✅ Detailed error logging  

#### sp_cleanse_address_data.sql
✅ State abbreviation standardization (50 states)  
✅ Street type standardization  
✅ Extra space removal  
✅ Zip code formatting  
✅ City name capitalization  
✅ Field trimming  

## Integration Points

### Informatica → PL/SQL
The workflow calls PL/SQL procedures via Pre-SQL and Post-SQL:

```
Session: s_validate_customer_data
  Pre-SQL: sp_validate_customer_data($$BATCH_ID, $$ERROR_THRESHOLD)

Session: s_cleanse_address_data
  Pre-SQL: sp_cleanse_address_data($$BATCH_ID)

Session: s_load_stg_orders
  Post-SQL: sp_check_referential_integrity('STG_ORDERS', $$BATCH_ID)

Session: s_calculate_metrics
  Pre-SQL: sp_calculate_customer_metrics($$START_DATE, $$END_DATE)

Session: s_aggregate_sales
  Pre-SQL: sp_aggregate_product_sales('DAILY', $$START_DATE, $$END_DATE)
```

### PL/SQL → Functions
Stored procedures call functions for business logic:

```
sp_calculate_customer_metrics
  ├─→ fn_calculate_risk_score()
  └─→ fn_get_customer_segment()
```

## Usage Examples

### Import Informatica Objects
```bash
# In Repository Manager
Repository → Import Objects
Select: source/transformations/reusable_transformations.xml
Select: source/mappings/m_customer_dimension_scd2.xml
Select: source/mappings/m_fact_orders_load.xml
Select: source/sessions/session_config.xml
Select: source/workflows/wf_customer_analytics_daily.xml
```

### Install PL/SQL Objects
```bash
sqlplus username/password@database
@source/ddl/create_tables.sql
cd source/plsql
@install_all_procedures.sql
```

### Execute Workflow
```bash
# Via Workflow Monitor (GUI)
Workflow Monitor → wf_customer_analytics_daily → Start

# Via Command Line
pmcmd startworkflow -sv IntegrationService \
  -f ETL_CUSTOMER_ANALYTICS \
  -w wf_customer_analytics_daily
```

## Dependencies

### Informatica Dependencies
```
Transformations (must import first)
    ↓
Mappings (depend on transformations)
    ↓
Session Configs (standalone)
    ↓
Workflows (depend on mappings and configs)
```

### Database Dependencies
```
Tables (create_tables.sql)
    ↓
Functions (fn_*.sql)
    ↓
Stored Procedures (sp_*.sql)
```

## Version Information

- **Informatica PowerCenter**: 10.x or higher
- **Oracle Database**: 11g or higher
- **Repository Version**: 12.5
- **XML Encoding**: UTF-8
- **Creation Date**: February 1, 2026

## File Sizes (Approximate)

```
Informatica XML Files:    ~150 KB
PL/SQL Scripts:          ~120 KB
DDL Scripts:             ~40 KB
Documentation:           ~180 KB
─────────────────────────────────
Total Project Size:      ~490 KB
```

## Maintenance

### Adding New Mappings
1. Create mapping XML in `source/mappings/`
2. Update workflow to include new session
3. Document in INFORMATICA_SCRIPTS_GUIDE.md

### Adding New Procedures
1. Create procedure SQL in `source/plsql/`
2. Add to install_all_procedures.sql
3. Update README.md with usage examples

### Modifying Workflow
1. Edit wf_customer_analytics_daily.xml
2. Test in development environment
3. Update documentation

## Support Files

All files are located in the `informatica-etl-project/` directory:

```
informatica-etl-project/
├── README.md                    ← Start here
├── QUICK_START.md              ← Quick setup guide
├── FILE_INVENTORY.md           ← This file
└── source/
    ├── mappings/               ← Informatica mappings
    ├── workflows/              ← Informatica workflows
    ├── sessions/               ← Session configurations
    ├── transformations/        ← Reusable transformations
    ├── plsql/                  ← Oracle stored procedures
    ├── ddl/                    ← Database DDL
    └── documentation/          ← Detailed guides
```

---

**Last Updated**: February 1, 2026  
**Project**: Informatica ETL with Oracle PL/SQL Integration  
**Status**: Complete and Ready for Use
