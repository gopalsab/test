#!/bin/bash
################################################################################
# test_local.sh - Local Testing Script for Order Processing ETL
#
# Purpose: Run the PySpark ETL locally to validate functionality before EMR deployment
#
# Usage: ./test_local.sh
################################################################################

set -e  # Exit on error

echo "================================================================================"
echo "Order Processing ETL - Local Testing"
echo "================================================================================"

# Configuration
INPUT_PATH="./source"
OUTPUT_PATH="./output"
SCRIPT_PATH="pyspark_etl/order_processing_etl.py"

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check if input files exist
echo ""
echo "Step 1: Validating input files..."
if [ ! -d "$INPUT_PATH" ]; then
    echo -e "${RED}ERROR: Input directory $INPUT_PATH does not exist${NC}"
    exit 1
fi

required_files=("CUSTMAST.DAT" "ORDTRANS.DAT" "PRODCAT.DAT" "PRICERULE.DAT")
for file in "${required_files[@]}"; do
    if [ ! -f "$INPUT_PATH/$file" ]; then
        echo -e "${RED}ERROR: Required file $INPUT_PATH/$file not found${NC}"
        exit 1
    fi
    echo -e "${GREEN}✓${NC} Found: $INPUT_PATH/$file"
done

# Clean up previous output
echo ""
echo "Step 2: Cleaning up previous output..."
if [ -d "$OUTPUT_PATH" ]; then
    rm -rf "$OUTPUT_PATH"
    echo -e "${GREEN}✓${NC} Removed previous output directory"
fi
mkdir -p "$OUTPUT_PATH"
echo -e "${GREEN}✓${NC} Created fresh output directory"

# Check if spark-submit is available
echo ""
echo "Step 3: Checking for Spark installation..."
if ! command -v spark-submit &> /dev/null; then
    echo -e "${RED}ERROR: spark-submit not found${NC}"
    echo "Please install PySpark: pip install pyspark>=3.3.0"
    exit 1
fi
echo -e "${GREEN}✓${NC} spark-submit found"

# Run the ETL
echo ""
echo "Step 4: Running PySpark ETL..."
echo "================================================================================"
spark-submit \
    --master local[*] \
    --conf spark.sql.adaptive.enabled=true \
    --conf spark.sql.adaptive.coalescePartitions.enabled=true \
    "$SCRIPT_PATH" \
    --input-path "$INPUT_PATH" \
    --output-path "$OUTPUT_PATH" \
    --run-local

EXIT_CODE=$?

if [ $EXIT_CODE -ne 0 ]; then
    echo ""
    echo -e "${RED}================================================================================"
    echo "ETL FAILED with exit code: $EXIT_CODE"
    echo "================================================================================${NC}"
    exit $EXIT_CODE
fi

# Verify outputs
echo ""
echo "================================================================================"
echo "Step 5: Verifying output files..."
expected_outputs=("validated_orders" "rejected_orders" "summary_report.txt")
all_outputs_exist=true

for output in "${expected_outputs[@]}"; do
    if [ -e "$OUTPUT_PATH/$output" ]; then
        echo -e "${GREEN}✓${NC} Found: $OUTPUT_PATH/$output"
        
        # Count records in CSV files
        if [[ "$output" == *"orders"* ]]; then
            # Find the actual CSV file (Spark creates a directory with part files)
            csv_file=$(find "$OUTPUT_PATH/$output" -name "*.csv" | head -1)
            if [ -f "$csv_file" ]; then
                record_count=$(tail -n +2 "$csv_file" | wc -l | tr -d ' ')
                echo "  → Records: $record_count"
            fi
        fi
    else
        echo -e "${RED}✗${NC} Missing: $OUTPUT_PATH/$output"
        all_outputs_exist=false
    fi
done

# Display summary report
echo ""
echo "================================================================================"
echo "Step 6: Summary Report Contents"
echo "================================================================================"
if [ -f "$OUTPUT_PATH/summary_report.txt" ]; then
    cat "$OUTPUT_PATH/summary_report.txt"
else
    echo -e "${RED}ERROR: Summary report not found${NC}"
    exit 1
fi

# Final status
echo ""
echo "================================================================================"
if [ "$all_outputs_exist" = true ]; then
    echo -e "${GREEN}LOCAL TESTING COMPLETED SUCCESSFULLY${NC}"
    echo "================================================================================"
    echo ""
    echo "Output files available in: $OUTPUT_PATH"
    echo "  - validated_orders/     : Orders that passed all validations"
    echo "  - rejected_orders/      : Orders that failed validation"
    echo "  - summary_report.txt    : Summary statistics and metrics"
    echo ""
    echo "Next step: Review outputs and deploy to EMR using ./deploy_to_emr.sh"
    exit 0
else
    echo -e "${RED}LOCAL TESTING FAILED - Some output files are missing${NC}"
    echo "================================================================================${NC}"
    exit 1
fi
