# Order Processing ETL - COBOL to PySpark Migration

## Overview

This project migrates a legacy COBOL ETL system (A06ET01 - Customer Order Processing) to modern PySpark running on Amazon EMR. The system processes customer orders, validates data, applies business rules, calculates totals, and generates reports.

## Project Structure

```
atx-custom-cbl-spark/
├── source/                          # Input data files (COBOL fixed-width format)
│   ├── CUSTMAST.DAT                # Customer master file
│   ├── ORDTRANS.DAT                # Order transaction file
│   ├── PRODCAT.DAT                 # Product catalog file
│   ├── PRICERULE.DAT               # Pricing rules file
│   └── cobol-code.cbl              # Original COBOL source code
├── pyspark_etl/                    # PySpark ETL implementation
│   └── order_processing_etl.py     # Main ETL script
├── requirements.txt                # Python dependencies
├── test_local.sh                   # Local testing script
├── deploy_to_emr.sh                # EMR deployment script
├── config.yaml                     # Configuration file (optional)
└── README.md                       # This file
```

## Features

### Data Processing
- **Fixed-width file parsing**: Reads COBOL-format data files with proper handling of implied decimals
- **Customer validation**: Verifies customer exists and is active
- **Product validation**: Checks product availability and status
- **Inventory checks**: Ensures sufficient stock for orders
- **Credit limit validation**: Validates order against customer credit
- **Pricing rules**: Applies dynamic discounts based on customer type and quantity
- **Financial calculations**: Computes subtotals, discounts, taxes, and profit margins

### Outputs
- **Validated orders**: CSV file with successfully processed orders
- **Rejected orders**: CSV file with validation failures and reasons
- **Summary report**: Text file with processing statistics and financial totals

## Prerequisites

### For Local Testing
- Python 3.7 or higher
- PySpark 3.3.0 or higher
- Java 8 or 11 (required by Spark)

### For EMR Deployment
- AWS CLI configured with appropriate credentials
- Access to Amazon EMR service
- S3 bucket for storing scripts and data
- Active EMR cluster (or permissions to create one)

## Installation

### Local Setup

1. Clone the repository:
   ```bash
   cd /path/to/atx-custom-cbl-spark
   ```

2. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```

3. Verify Spark installation:
   ```bash
   spark-submit --version
   ```

## Usage

### Local Testing

Run the ETL locally to validate functionality before EMR deployment:

```bash
./test_local.sh
```

This script:
1. Validates input files exist
2. Cleans previous output
3. Runs the PySpark ETL using spark-submit
4. Verifies output files are created
5. Displays the summary report

**Expected output files** (in `./output/`):
- `validated_orders/` - Directory with CSV file(s) of valid orders
- `rejected_orders/` - Directory with CSV file(s) of rejected orders
- `summary_report.txt` - Summary statistics and metrics

### EMR Deployment

Deploy to Amazon EMR for production processing:

```bash
# Option 1: Provide cluster ID as argument
./deploy_to_emr.sh j-XXXXXXXXXXXXX

# Option 2: Script will prompt for cluster ID
./deploy_to_emr.sh
```

**Before running**, update the S3 bucket configuration:
```bash
# Edit deploy_to_emr.sh and update:
S3_BUCKET="your-actual-bucket-name"

# Or set as environment variable:
export S3_BUCKET="your-actual-bucket-name"
./deploy_to_emr.sh
```

The deployment script:
1. Uploads the PySpark script to S3
2. Uploads input data files to S3
3. Validates the EMR cluster is ready
4. Submits the Spark job as an EMR step
5. Monitors execution status
6. Provides commands to download results

### Manual Execution

You can also run the ETL manually with custom parameters:

```bash
# Local execution
spark-submit \
    --master local[*] \
    pyspark_etl/order_processing_etl.py \
    --input-path ./source \
    --output-path ./output \
    --run-local

# EMR execution (after uploading to S3)
aws emr add-steps \
    --cluster-id j-XXXXXXXXXXXXX \
    --steps Type=Spark,Name="Order Processing ETL",Args=[\
--deploy-mode,cluster,\
--conf,spark.sql.adaptive.enabled=true,\
s3://your-bucket/scripts/order_processing_etl.py,\
--input-path,s3://your-bucket/input-data/,\
--output-path,s3://your-bucket/output/\
]
```

## Configuration

### Command-Line Arguments

| Argument | Required | Description | Example |
|----------|----------|-------------|---------|
| `--input-path` | Yes | Path to input data files | `./source` or `s3://bucket/input/` |
| `--output-path` | Yes | Path for output files | `./output` or `s3://bucket/output/` |
| `--run-local` | No | Run in local mode (default: YARN for EMR) | Add flag for local testing |

### Spark Configuration

The ETL uses these Spark optimizations:
- `spark.sql.adaptive.enabled=true` - Adaptive query execution
- `spark.sql.adaptive.coalescePartitions.enabled=true` - Dynamic partition coalescing
- `spark.sql.shuffle.partitions=200` - Shuffle partitions (EMR only)
- `master=local[*]` - Use all CPU cores (local mode)

### Optional: Configuration File

Create `config.yaml` for environment-specific settings:

```yaml
# AWS Configuration
s3_bucket: "your-bucket-name"
s3_script_prefix: "emr-jobs/order-processing-etl"
s3_data_prefix: "input-data/order-processing"

# EMR Configuration
emr_cluster_id: "j-XXXXXXXXXXXXX"
emr_instance_type: "m5.xlarge"
emr_instance_count: 3

# Spark Configuration
spark_configs:
  spark.sql.adaptive.enabled: "true"
  spark.sql.shuffle.partitions: "200"
  spark.executor.memory: "4g"
  spark.executor.cores: "2"
```

## Data Format

### Input Files (COBOL Fixed-Width Format)

All input files use fixed-width format matching the original COBOL record layouts:

**CUSTMAST.DAT** - Customer Master (105 bytes per record)
- Positions 1-10: Customer ID
- Positions 11-60: Customer Name
- Positions 61-62: Customer Type (RT/WS/EN)
- Positions 63-73: Credit Limit (implied decimal)
- Positions 74-84: Current Balance (implied decimal)
- And more...

**ORDTRANS.DAT** - Order Transactions (89 bytes per record)
- Positions 1-12: Order ID
- Positions 13-22: Customer ID
- Positions 23-30: Order Date (YYYYMMDD)
- And more...

See `source/cobol-code.cbl` for complete record layouts.

### Output Files (CSV Format)

**validated_orders.csv** - Successfully processed orders
```csv
order_id,customer_id,customer_name,product_id,product_name,quantity,unit_price,subtotal,discount_amount,tax_amount,total_amount,profit_margin,processing_date
```

**rejected_orders.csv** - Failed validations
```csv
order_id,customer_id,rejection_code,rejection_reason,processing_date
```

**Rejection Codes:**
- `CNF` - Customer Not Found
- `IAC` - Inactive Customer
- `PNF` - Product Not Found
- `PIA` - Product Inactive
- `IST` - Insufficient Stock
- `IQT` - Invalid Quantity
- `CLE` - Credit Limit Exceeded

## Validation Criteria

The ETL validates orders against these business rules (matching COBOL logic):

1. **Customer Validation**
   - Customer must exist in master file
   - Customer status must be 'A' (Active)

2. **Product Validation**
   - Product must exist in catalog
   - Product status must be 'A' (Active)
   - Sufficient stock must be available

3. **Quantity Validation**
   - Quantity must be greater than zero

4. **Credit Validation**
   - Order total must not exceed available credit
   - Available credit = Credit limit - Current balance

5. **Pricing Rules**
   - Applies maximum discount from pricing rules or order discount
   - Rules matched by customer type and quantity ranges

## Troubleshooting

### Local Testing Issues

**Error: spark-submit not found**
```bash
# Install PySpark
pip install pyspark>=3.3.0

# Verify installation
spark-submit --version
```

**Error: Java not found**
```bash
# Install Java 8 or 11
# macOS:
brew install openjdk@11

# Ubuntu/Debian:
sudo apt-get install openjdk-11-jdk

# Verify:
java -version
```

**Error: Input files not found**
- Ensure you're running from the project root directory
- Verify files exist in `./source/` directory
- Check file names match exactly (case-sensitive)

### EMR Deployment Issues

**Error: AWS CLI not found**
```bash
# Install AWS CLI
pip install awscli

# Configure credentials
aws configure
```

**Error: Cluster not in WAITING state**
- Cluster may be terminating or bootstrapping
- Wait for cluster to reach WAITING or RUNNING state
- Check cluster status: `aws emr describe-cluster --cluster-id j-XXXXXXXXXXXXX`

**Error: Step failed on EMR**
```bash
# View step details
aws emr describe-step --cluster-id j-XXXXXXXXXXXXX --step-id s-XXXXXXXXXXXXX

# View logs (if logging enabled)
aws s3 ls s3://your-bucket/logs/j-XXXXXXXXXXXXX/steps/s-XXXXXXXXXXXXX/
```

**Error: S3 access denied**
- Verify EMR cluster has IAM role with S3 permissions
- Check S3 bucket permissions
- Ensure bucket exists: `aws s3 ls s3://your-bucket/`

## Performance Considerations

### Local Testing
- Uses all available CPU cores (`local[*]`)
- Suitable for development and small datasets
- Memory: ~2-4GB recommended

### EMR Production
- Adjust instance types based on data volume
- Recommended: m5.xlarge or larger for nodes
- Enable S3 logging for debugging
- Use adaptive query execution for optimization

### Data Volume Guidelines
- Small (<1GB): Local testing suitable
- Medium (1-100GB): 3-5 node EMR cluster
- Large (>100GB): 10+ node EMR cluster with optimized partitioning

## Migration Notes

This PySpark implementation maintains functional equivalence with the original COBOL program (A06ET01):

- **Data structures**: COBOL PIC clauses mapped to Spark DataTypes
- **File I/O**: Sequential/indexed file access replaced with DataFrame operations
- **Joins**: COBOL INVALID KEY checks implemented as left joins with null checks
- **Calculations**: All COMPUTE statements translated to DataFrame expressions
- **Validation logic**: IF-THEN-ELSE statements mapped to when/otherwise operations
- **Aggregations**: Working storage accumulators replaced with Spark aggregations
- **Reports**: Fixed-format report maintained in summary output

## Support

For issues or questions:
1. Check the troubleshooting section above
2. Review the COBOL source code in `source/cobol-code.cbl` for business logic
3. Examine PySpark implementation in `pyspark_etl/order_processing_etl.py`
4. Check logs in `./output/` (local) or S3 (EMR)

## License

This migration project is provided as-is for internal use.
