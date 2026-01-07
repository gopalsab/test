# COBOL to PySpark Migration: A06ET01 Customer Order Processing System

## Overview
This project migrates the COBOL A06ET01 Customer Order Processing ETL system to PySpark running on Amazon EMR, enabling cloud-native distributed processing with improved scalability and maintainability.

## Project Structure
```
source/
├── order_processing_etl.py     # Main ETL application
├── schemas.py                   # Data structure definitions
├── config.py                    # Configuration parameters
├── file_parsers.py              # Fixed-width file parsers
├── validation_rules.py          # Business validation logic
├── calculations.py              # Calculation and pricing logic
├── aggregations.py              # Summary statistics
├── output_writers.py            # Output file writers
├── run_order_etl.sh             # Job orchestration script
├── emr_config.json              # EMR Spark configuration
├── tests/                       # Test suite
├── docs/                        # Documentation
├── CUSTMAST.DAT                 # Input: Customer master
├── ORDTRANS.DAT                 # Input: Order transactions
├── PRODCAT.DAT                  # Input: Product catalog
└── PRICERULE.DAT                # Input: Pricing rules
```

## Quick Start

### Local Testing
```bash
# Run with local data files
./run_order_etl.sh --local-mode

# Run with specific log level
./run_order_etl.sh --local-mode --log-level DEBUG
```

### EMR Deployment
```bash
# Run on EMR cluster with S3 paths
./run_order_etl.sh \
  --customer-master s3://my-bucket/input/CUSTMAST.DAT \
  --order-transactions s3://my-bucket/input/ORDTRANS.DAT \
  --product-catalog s3://my-bucket/input/PRODCAT.DAT \
  --pricing-rules s3://my-bucket/input/PRICERULE.DAT \
  --validated-orders s3://my-bucket/output/validated_orders \
  --rejected-orders s3://my-bucket/output/rejected_orders \
  --summary-report s3://my-bucket/output/summary_report \
  --audit-log s3://my-bucket/output/audit_log \
  --deploy-mode cluster \
  --executor-memory 8g \
  --num-executors 10
```

## Features

### COBOL Program Coverage
- ✅ FILE-CONTROL: All 8 files (4 input, 4 output)
- ✅ DATA DIVISION: Complete schema mapping with PIC clauses
- ✅ PROCEDURE DIVISION: All paragraphs implemented
  - 1000-INITIALIZATION
  - 2000-LOAD-PRICING-RULES
  - 3000-PROCESS-ORDERS (3100-3800 sub-paragraphs)
  - 4000-GENERATE-SUMMARY-REPORT
  - 9000-TERMINATION

### Validation Rules
- Customer existence and status validation (CNF, IAC)
- Product existence, status, and stock validation (PNF, PIA, IST)
- Quantity validation (IQT)
- Credit limit validation (CLE)

### Calculations
- Subtotal: quantity × base_price
- Pricing rules application with maximum discount selection
- Discount amount: subtotal × discount_pct / 100
- Tax calculation (conditional on taxable flag)
- Total amount: subtotal - discount + tax
- Profit margin: total - (quantity × cost_price)

### Performance Optimizations
- Adaptive Query Execution (AQE) enabled
- Broadcast joins for dimension tables
- DataFrame caching for indexed lookups
- Parquet compression (snappy)
- Dynamic partition pruning
- Kryo serialization

## Input Files
| File | Format | Records | Description |
|------|--------|---------|-------------|
| CUSTMAST.DAT | Fixed-width | 52 | Customer master data |
| ORDTRANS.DAT | Fixed-width | 12 | Order transactions |
| PRODCAT.DAT | Fixed-width | 12 | Product catalog |
| PRICERULE.DAT | Fixed-width | 22 | Pricing rules |

## Output Files
| File | Format | Schema | Description |
|------|--------|--------|-------------|
| validated_orders/ | Parquet/CSV | 13 fields | Successfully processed orders |
| rejected_orders/ | Parquet/CSV | 5 fields | Rejected orders with reasons |
| summary_report/ | CSV | 14 metrics | Aggregated statistics |
| audit_log/ | CSV | 5 fields | Process execution log |

## Requirements
- Python 3.7+
- PySpark 3.x
- Amazon EMR 6.x or local Spark installation

## Configuration
Edit `config.py` to modify:
- Spark configuration parameters
- EMR cluster settings
- Input/output paths
- Processing options

## Testing
```bash
cd tests/
python test_schemas.py
# Additional tests require PySpark
pytest
```

## Documentation
- [Architecture Overview](docs/architecture.md)
- [COBOL to PySpark Mapping](docs/cobol_to_pyspark_mapping.md)
- [EMR Deployment Guide](docs/emr_deployment_guide.md)
- [Operational Runbook](docs/operational_runbook.md)
- [Troubleshooting Guide](docs/troubleshooting_guide.md)
- [Data Mapping Specification](data_mapping.md)

## Migration Summary
- **Lines of COBOL**: 650+ lines
- **PySpark Modules**: 8 Python files
- **Total Python Code**: ~2,500 lines
- **Test Coverage**: Comprehensive unit and integration tests
- **Performance**: Scalable distributed processing on EMR

## Authors
- Migration Team
- Date: 2026-01-07

## License
See COBOL source file header for copyright and license information.
