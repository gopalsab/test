# COBOL to PySpark Migration - Simplified Demo

This project demonstrates the migration of a COBOL ETL batch processing system to modern PySpark for execution on cloud-based distributed systems.

## Overview

The original COBOL program (A06ET01) processes customer orders through:
1. Reading fixed-width flat files (customer master, orders, products, pricing rules)
2. Validating orders through multiple business rules
3. Calculating prices with discounts and taxes
4. Generating validated/rejected order outputs and summary reports

This PySpark implementation replicates the exact COBOL business logic using distributed DataFrame operations.

## Key Transformation Mappings

### COBOL Verbs → PySpark Operations
- `READ` → `spark.read.text()` + DataFrame operations
- `WRITE` → `df.write.csv()`
- `IF-THEN-ELSE` → `when().otherwise()`
- `COMPUTE` → `withColumn()` with mathematical expressions
- `PERFORM` loops → DataFrame transformations
- `SORT` → `orderBy()` / `sort()`

### COBOL PIC Clauses → Spark Data Types
- `PIC 9(n)` → IntegerType or LongType
- `PIC 9(n)V99` → DecimalType(n+2, 2)
- `PIC X(n)` → StringType
- `PIC S9(n)` → Signed numeric types

### COBOL File Operations → Spark DataFrame Operations
- Sequential file READ → `spark.read.text()` with schema
- Indexed file lookup → DataFrame `join()` operations
- File WRITE → `df.write.csv()` or `df.write.parquet()`

## Project Structure

```
source-copy/
├── order_processing_etl.py    # Main orchestration (COBOL: 0000-MAIN-PROCESS)
├── data_readers.py             # Fixed-width file parsing (COBOL: READ statements)
├── business_logic.py           # Validation rules (COBOL: PROCEDURE DIVISION)
├── data_writers.py             # Output generation (COBOL: WRITE statements)
├── schemas.py                  # Data structure definitions (COBOL: DATA DIVISION)
├── CUSTMAST.DAT               # Customer master file (105 bytes/record)
├── ORDTRANS.DAT               # Order transactions (89 bytes/record)
├── PRODCAT.DAT                # Product catalog (119 bytes/record)
└── PRICERULE.DAT              # Pricing rules (42 bytes/record)
```

## COBOL Paragraph to PySpark Function Mapping

| COBOL Paragraph | PySpark Function | Purpose |
|---|---|---|
| 0000-MAIN-PROCESS | `main_process()` | Main orchestration |
| 1000-INITIALIZATION | `initialization()` | Setup and logging |
| 2000-LOAD-PRICING-RULES | `load_pricing_rules()` | Load reference data |
| 3000-PROCESS-ORDERS | `process_all_orders()` | Order processing loop |
| 3200-VALIDATE-CUSTOMER | `validate_customer()` | Customer validation |
| 3300-VALIDATE-PRODUCT | `validate_product()` | Product validation |
| 3400-VALIDATE-QUANTITY | `validate_quantity()` | Quantity checks |
| 3500-CALCULATE-ORDER-TOTALS | `calculate_order_totals()` | Price calculations |
| 3510-APPLY-PRICING-RULES | `apply_pricing_rules()` | Discount logic |
| 3600-CHECK-CREDIT-LIMIT | `check_credit_limit()` | Credit validation |
| 4000-GENERATE-SUMMARY-REPORT | `write_summary_report()` | Summary generation |
| 9000-TERMINATION | `termination()` | Cleanup and logging |

## Running the Demo

### Prerequisites
- Python 3.7+
- PySpark 3.x

### Installation
```bash
pip install pyspark
```

### Validation
```bash
python3 validate.py
```

### Execution (Local Mode)
```bash
python3 order_processing_etl.py
```

### Expected Output
The script will process all orders and generate:
- `output/validated_orders/` - Successfully validated orders (CSV)
- `output/rejected_orders/` - Rejected orders with reasons (CSV)
- `output/summary_report.txt` - Processing summary report
- `output/audit_log.txt` - Audit trail

## Simplifications for Demo Purposes

This demo version prioritizes clarity and readability over production robustness:

1. **Logging**: Simple print statements instead of structured logging framework
2. **Error Handling**: Basic try-except blocks instead of comprehensive error management
3. **Configuration**: Hardcoded defaults instead of extensive command-line arguments
4. **Output Format**: CSV only instead of multiple format options (Parquet, etc.)
5. **Spark Configuration**: Minimal local[*] setup instead of EMR-optimized settings

## Migration Benefits

- **Scalability**: Distributed processing across cluster nodes
- **Cloud-Native**: Ready for AWS EMR, Azure HDInsight, or GCP Dataproc
- **Maintainability**: Modern Python syntax with clear function boundaries
- **Flexibility**: Easy to modify business rules and add new validations
- **Performance**: Spark's in-memory processing and query optimization
- **Cost-Effective**: Pay-per-use cloud pricing vs. mainframe costs

## Original COBOL Program Flow

```
0000-MAIN-PROCESS
  PERFORM 1000-INITIALIZATION
  PERFORM 2000-LOAD-PRICING-RULES
  PERFORM 3000-PROCESS-ORDERS UNTIL WS-EOF-ORDER
    PERFORM 3100-VALIDATE-ORDER
      PERFORM 3200-VALIDATE-CUSTOMER
      PERFORM 3300-VALIDATE-PRODUCT
      PERFORM 3400-VALIDATE-QUANTITY
      PERFORM 3500-CALCULATE-ORDER-TOTALS
        PERFORM 3510-APPLY-PRICING-RULES
      PERFORM 3600-CHECK-CREDIT-LIMIT
      PERFORM 3700-WRITE-VALIDATED-ORDER or 3800-WRITE-REJECTED-ORDER
  PERFORM 4000-GENERATE-SUMMARY-REPORT
  PERFORM 9000-TERMINATION
  STOP RUN
```

This exact procedural flow is preserved in the PySpark implementation through sequential function calls.

## Business Rules Implemented

1. **Customer Validation**: Customer must exist and have active status
2. **Product Validation**: Product must exist, be active, and have sufficient stock
3. **Quantity Validation**: Order quantity must be greater than zero
4. **Pricing Rules**: Volume-based discounts applied based on customer type and quantity
5. **Tax Calculation**: Tax applied only if product is taxable
6. **Credit Limit**: Order total must not exceed customer's available credit
7. **Profit Margin**: Calculated as (total - cost) for reporting

## Author
Migration Team, 2026-01-09
