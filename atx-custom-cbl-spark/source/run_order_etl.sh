#!/bin/bash
##########################################################################
# EMR Job Orchestration Wrapper Script
# Submits order_processing_etl.py to Spark with EMR configuration
# COBOL: Equivalent to JCL job submission script
##########################################################################

set -e  # Exit on error

# Script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Default configuration
APP_NAME="COBOL_A06ET01_Order_Processing_ETL"
EXECUTOR_MEMORY="${EXECUTOR_MEMORY:-4g}"
EXECUTOR_CORES="${EXECUTOR_CORES:-2}"
DRIVER_MEMORY="${DRIVER_MEMORY:-2g}"
NUM_EXECUTORS="${NUM_EXECUTORS:-4}"
DEPLOY_MODE="${DEPLOY_MODE:-client}"

# Input/output paths (override with environment variables or command-line args)
CUSTOMER_MASTER="${CUSTOMER_MASTER:-./CUSTMAST.DAT}"
ORDER_TRANSACTIONS="${ORDER_TRANSACTIONS:-./ORDTRANS.DAT}"
PRODUCT_CATALOG="${PRODUCT_CATALOG:-./PRODCAT.DAT}"
PRICING_RULES="${PRICING_RULES:-./PRICERULE.DAT}"
VALIDATED_ORDERS="${VALIDATED_ORDERS:-./output/validated_orders}"
REJECTED_ORDERS="${REJECTED_ORDERS:-./output/rejected_orders}"
SUMMARY_REPORT="${SUMMARY_REPORT:-./output/summary_report}"
AUDIT_LOG="${AUDIT_LOG:-./output/audit_log}"

# Spark configuration
SPARK_SUBMIT="${SPARK_SUBMIT:-spark-submit}"
LOG_LEVEL="${LOG_LEVEL:-INFO}"
OUTPUT_FORMAT="${OUTPUT_FORMAT:-parquet}"

##########################################################################
# Functions
##########################################################################

print_usage() {
    cat << EOF
Usage: $0 [OPTIONS]

EMR Job Orchestration Wrapper for Order Processing ETL

OPTIONS:
  --customer-master PATH      Customer master input file
  --order-transactions PATH   Order transactions input file
  --product-catalog PATH      Product catalog input file
  --pricing-rules PATH        Pricing rules input file
  --validated-orders PATH     Validated orders output path
  --rejected-orders PATH      Rejected orders output path
  --summary-report PATH       Summary report output path
  --audit-log PATH            Audit log output path
  --executor-memory SIZE      Executor memory (default: 4g)
  --executor-cores NUM        Executor cores (default: 2)
  --driver-memory SIZE        Driver memory (default: 2g)
  --num-executors NUM         Number of executors (default: 4)
  --deploy-mode MODE          Deploy mode: client or cluster (default: client)
  --log-level LEVEL           Log level: DEBUG, INFO, WARNING, ERROR (default: INFO)
  --output-format FORMAT      Output format: parquet or csv (default: parquet)
  --local-mode                Run in local mode for testing
  --help                      Display this help message

EXAMPLES:
  # Run with default local paths
  $0 --local-mode

  # Run on EMR with S3 paths
  $0 --customer-master s3://bucket/input/CUSTMAST.DAT \\
     --order-transactions s3://bucket/input/ORDTRANS.DAT \\
     --validated-orders s3://bucket/output/validated_orders \\
     --deploy-mode cluster

EOF
}

log_info() {
    echo "[INFO] $(date '+%Y-%m-%d %H:%M:%S') - $*"
}

log_error() {
    echo "[ERROR] $(date '+%Y-%m-%d %H:%M:%S') - $*" >&2
}

##########################################################################
# Parse Arguments
##########################################################################

LOCAL_MODE=false

while [[ $# -gt 0 ]]; do
    case $1 in
        --customer-master)
            CUSTOMER_MASTER="$2"
            shift 2
            ;;
        --order-transactions)
            ORDER_TRANSACTIONS="$2"
            shift 2
            ;;
        --product-catalog)
            PRODUCT_CATALOG="$2"
            shift 2
            ;;
        --pricing-rules)
            PRICING_RULES="$2"
            shift 2
            ;;
        --validated-orders)
            VALIDATED_ORDERS="$2"
            shift 2
            ;;
        --rejected-orders)
            REJECTED_ORDERS="$2"
            shift 2
            ;;
        --summary-report)
            SUMMARY_REPORT="$2"
            shift 2
            ;;
        --audit-log)
            AUDIT_LOG="$2"
            shift 2
            ;;
        --executor-memory)
            EXECUTOR_MEMORY="$2"
            shift 2
            ;;
        --executor-cores)
            EXECUTOR_CORES="$2"
            shift 2
            ;;
        --driver-memory)
            DRIVER_MEMORY="$2"
            shift 2
            ;;
        --num-executors)
            NUM_EXECUTORS="$2"
            shift 2
            ;;
        --deploy-mode)
            DEPLOY_MODE="$2"
            shift 2
            ;;
        --log-level)
            LOG_LEVEL="$2"
            shift 2
            ;;
        --output-format)
            OUTPUT_FORMAT="$2"
            shift 2
            ;;
        --local-mode)
            LOCAL_MODE=true
            shift
            ;;
        --help)
            print_usage
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            print_usage
            exit 1
            ;;
    esac
done

##########################################################################
# Main Execution
##########################################################################

log_info "=========================================="
log_info "Order Processing ETL - EMR Job Submission"
log_info "=========================================="

# Build spark-submit command
SPARK_CMD="$SPARK_SUBMIT"
SPARK_CMD="$SPARK_CMD --name \"$APP_NAME\""
SPARK_CMD="$SPARK_CMD --executor-memory $EXECUTOR_MEMORY"
SPARK_CMD="$SPARK_CMD --executor-cores $EXECUTOR_CORES"
SPARK_CMD="$SPARK_CMD --driver-memory $DRIVER_MEMORY"
SPARK_CMD="$SPARK_CMD --num-executors $NUM_EXECUTORS"
SPARK_CMD="$SPARK_CMD --deploy-mode $DEPLOY_MODE"
SPARK_CMD="$SPARK_CMD --conf spark.sql.adaptive.enabled=true"
SPARK_CMD="$SPARK_CMD --conf spark.sql.adaptive.coalescePartitions.enabled=true"
SPARK_CMD="$SPARK_CMD --conf spark.serializer=org.apache.spark.serializer.KryoSerializer"

# Add Python files
SPARK_CMD="$SPARK_CMD --py-files $SCRIPT_DIR/schemas.py,$SCRIPT_DIR/config.py,$SCRIPT_DIR/file_parsers.py,$SCRIPT_DIR/validation_rules.py,$SCRIPT_DIR/calculations.py,$SCRIPT_DIR/aggregations.py,$SCRIPT_DIR/output_writers.py"

# Add main application
SPARK_CMD="$SPARK_CMD $SCRIPT_DIR/order_processing_etl.py"

# Add application arguments
SPARK_CMD="$SPARK_CMD --customer-master $CUSTOMER_MASTER"
SPARK_CMD="$SPARK_CMD --order-transactions $ORDER_TRANSACTIONS"
SPARK_CMD="$SPARK_CMD --product-catalog $PRODUCT_CATALOG"
SPARK_CMD="$SPARK_CMD --pricing-rules $PRICING_RULES"
SPARK_CMD="$SPARK_CMD --validated-orders $VALIDATED_ORDERS"
SPARK_CMD="$SPARK_CMD --rejected-orders $REJECTED_ORDERS"
SPARK_CMD="$SPARK_CMD --summary-report $SUMMARY_REPORT"
SPARK_CMD="$SPARK_CMD --audit-log $AUDIT_LOG"
SPARK_CMD="$SPARK_CMD --log-level $LOG_LEVEL"
SPARK_CMD="$SPARK_CMD --output-format $OUTPUT_FORMAT"

if [ "$LOCAL_MODE" = true ]; then
    SPARK_CMD="$SPARK_CMD --local-mode"
fi

log_info "Configuration:"
log_info "  Executor Memory: $EXECUTOR_MEMORY"
log_info "  Executor Cores: $EXECUTOR_CORES"
log_info "  Driver Memory: $DRIVER_MEMORY"
log_info "  Number of Executors: $NUM_EXECUTORS"
log_info "  Deploy Mode: $DEPLOY_MODE"
log_info "  Local Mode: $LOCAL_MODE"
log_info ""
log_info "Input Files:"
log_info "  Customer Master: $CUSTOMER_MASTER"
log_info "  Order Transactions: $ORDER_TRANSACTIONS"
log_info "  Product Catalog: $PRODUCT_CATALOG"
log_info "  Pricing Rules: $PRICING_RULES"
log_info ""
log_info "Output Paths:"
log_info "  Validated Orders: $VALIDATED_ORDERS"
log_info "  Rejected Orders: $REJECTED_ORDERS"
log_info "  Summary Report: $SUMMARY_REPORT"
log_info "  Audit Log: $AUDIT_LOG"
log_info ""

# Execute spark-submit
log_info "Submitting Spark job..."
log_info "Command: $SPARK_CMD"
log_info ""

eval $SPARK_CMD
EXIT_CODE=$?

if [ $EXIT_CODE -eq 0 ]; then
    log_info "=========================================="
    log_info "Job completed successfully!"
    log_info "=========================================="
else
    log_error "=========================================="
    log_error "Job failed with exit code: $EXIT_CODE"
    log_error "=========================================="
fi

exit $EXIT_CODE
