#!/bin/bash

################################################################################
# EMR Job Submission Script
# Purpose: Submit Customer Analytics ETL PySpark job to Amazon EMR
# Usage: ./submit_emr_job.sh [options]
################################################################################

set -e

# Default Configuration
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# Default S3 paths (can be overridden with environment variables or arguments)
S3_SCRIPT_BUCKET="${S3_SCRIPT_BUCKET:-customer-analytics-scripts}"
S3_DATA_BUCKET="${S3_DATA_BUCKET:-customer-analytics-data}"
S3_LOGS_BUCKET="${S3_LOGS_BUCKET:-customer-analytics-logs}"

# EMR Configuration
EMR_CLUSTER_ID="${EMR_CLUSTER_ID:-}"
EMR_CLUSTER_NAME="${EMR_CLUSTER_NAME:-customer-analytics-etl-cluster}"
EMR_RELEASE_LABEL="${EMR_RELEASE_LABEL:-emr-6.15.0}"
EMR_REGION="${AWS_REGION:-us-east-1}"

# Job Parameters
START_DATE="${START_DATE:-$(date -v-1d +%Y-%m-%d)}"
END_DATE="${END_DATE:-$(date +%Y-%m-%d)}"
ERROR_THRESHOLD="${ERROR_THRESHOLD:-5.0}"

# Spark Configuration
EXECUTOR_MEMORY="${EXECUTOR_MEMORY:-4G}"
DRIVER_MEMORY="${DRIVER_MEMORY:-2G}"
NUM_EXECUTORS="${NUM_EXECUTORS:-5}"
EXECUTOR_CORES="${EXECUTOR_CORES:-2}"

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

################################################################################
# Functions
################################################################################

print_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

print_usage() {
    cat << EOF
Usage: $0 [options]

Options:
    -c, --cluster-id CLUSTER_ID     Existing EMR cluster ID (optional)
    -n, --cluster-name NAME         EMR cluster name (for new cluster)
    -s, --start-date DATE           Start date (YYYY-MM-DD)
    -e, --end-date DATE             End date (YYYY-MM-DD)
    -t, --error-threshold FLOAT     Error threshold percentage
    -r, --region REGION             AWS region
    -h, --help                      Show this help message

Environment Variables:
    S3_SCRIPT_BUCKET                S3 bucket for scripts
    S3_DATA_BUCKET                  S3 bucket for data
    S3_LOGS_BUCKET                  S3 bucket for logs
    EMR_CLUSTER_ID                  Existing EMR cluster ID
    AWS_REGION                      AWS region

Examples:
    # Submit to existing cluster
    ./submit_emr_job.sh --cluster-id j-XXXXXXXXXXXXX

    # Create new cluster and submit job
    ./submit_emr_job.sh --cluster-name my-etl-cluster

    # With custom date range
    ./submit_emr_job.sh -c j-XXXXX -s 2026-01-01 -e 2026-01-31

EOF
}

upload_to_s3() {
    local source_file="$1"
    local s3_destination="$2"
    
    print_info "Uploading $source_file to $s3_destination"
    
    if aws s3 cp "$source_file" "$s3_destination" --region "$EMR_REGION"; then
        print_info "Upload successful"
    else
        print_error "Failed to upload $source_file"
        exit 1
    fi
}

create_emr_cluster() {
    print_info "Creating new EMR cluster: $EMR_CLUSTER_NAME"
    
    local cluster_id=$(aws emr create-cluster \
        --name "$EMR_CLUSTER_NAME" \
        --release-label "$EMR_RELEASE_LABEL" \
        --applications Name=Spark Name=Hadoop Name=Hive \
        --instance-type m5.xlarge \
        --instance-count 3 \
        --use-default-roles \
        --log-uri "s3://${S3_LOGS_BUCKET}/emr/" \
        --enable-debugging \
        --auto-terminate \
        --region "$EMR_REGION" \
        --query 'ClusterId' \
        --output text)
    
    if [ -z "$cluster_id" ]; then
        print_error "Failed to create EMR cluster"
        exit 1
    fi
    
    print_info "EMR cluster created: $cluster_id"
    print_info "Waiting for cluster to be in WAITING state..."
    
    aws emr wait cluster-running --cluster-id "$cluster_id" --region "$EMR_REGION"
    
    echo "$cluster_id"
}

submit_spark_job() {
    local cluster_id="$1"
    
    print_info "Submitting Spark job to cluster: $cluster_id"
    
    local step_id=$(aws emr add-steps \
        --cluster-id "$cluster_id" \
        --region "$EMR_REGION" \
        --steps Type=Spark,Name="Customer Analytics ETL Job",ActionOnFailure=CONTINUE,Args=[--deploy-mode,cluster,--master,yarn,--executor-memory,${EXECUTOR_MEMORY},--driver-memory,${DRIVER_MEMORY},--num-executors,${NUM_EXECUTORS},--executor-cores,${EXECUTOR_CORES},--conf,spark.sql.adaptive.enabled=true,--conf,spark.dynamicAllocation.enabled=true,--files,s3://${S3_SCRIPT_BUCKET}/config/schema_mappings.json,s3://${S3_SCRIPT_BUCKET}/config/emr_config.json,s3://${S3_SCRIPT_BUCKET}/pyspark_jobs/customer_analytics_etl.py,--start-date,${START_DATE},--end-date,${END_DATE},--error-threshold,${ERROR_THRESHOLD},--s3-input-path,s3://${S3_DATA_BUCKET}/staging/,--s3-output-path,s3://${S3_DATA_BUCKET}/warehouse/,--schema-mapping,schema_mappings.json,--emr-config,emr_config.json] \
        --query 'StepIds[0]' \
        --output text)
    
    if [ -z "$step_id" ]; then
        print_error "Failed to submit Spark job"
        exit 1
    fi
    
    print_info "Spark job submitted successfully"
    print_info "Step ID: $step_id"
    
    echo "$step_id"
}

check_step_status() {
    local cluster_id="$1"
    local step_id="$2"
    
    print_info "Checking step status..."
    
    local status=$(aws emr describe-step \
        --cluster-id "$cluster_id" \
        --step-id "$step_id" \
        --region "$EMR_REGION" \
        --query 'Step.Status.State' \
        --output text)
    
    echo "$status"
}

################################################################################
# Main Script
################################################################################

print_info "========================================================"
print_info "Customer Analytics ETL - EMR Job Submission"
print_info "========================================================"

# Parse command-line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -c|--cluster-id)
            EMR_CLUSTER_ID="$2"
            shift 2
            ;;
        -n|--cluster-name)
            EMR_CLUSTER_NAME="$2"
            shift 2
            ;;
        -s|--start-date)
            START_DATE="$2"
            shift 2
            ;;
        -e|--end-date)
            END_DATE="$2"
            shift 2
            ;;
        -t|--error-threshold)
            ERROR_THRESHOLD="$2"
            shift 2
            ;;
        -r|--region)
            EMR_REGION="$2"
            shift 2
            ;;
        -h|--help)
            print_usage
            exit 0
            ;;
        *)
            print_error "Unknown option: $1"
            print_usage
            exit 1
            ;;
    esac
done

# Display configuration
print_info "Configuration:"
print_info "  Region: $EMR_REGION"
print_info "  Cluster ID: ${EMR_CLUSTER_ID:-<will create new>}"
print_info "  Cluster Name: $EMR_CLUSTER_NAME"
print_info "  Start Date: $START_DATE"
print_info "  End Date: $END_DATE"
print_info "  Error Threshold: $ERROR_THRESHOLD"
print_info "  S3 Script Bucket: $S3_SCRIPT_BUCKET"
print_info "  S3 Data Bucket: $S3_DATA_BUCKET"
print_info "  S3 Logs Bucket: $S3_LOGS_BUCKET"
print_info "========================================================"

# Check AWS CLI is installed
if ! command -v aws &> /dev/null; then
    print_error "AWS CLI is not installed. Please install it first."
    exit 1
fi

# Check AWS credentials are configured
if ! aws sts get-caller-identity --region "$EMR_REGION" &> /dev/null; then
    print_error "AWS credentials are not configured or invalid"
    exit 1
fi

# Step 1: Upload PySpark job and configuration files to S3
print_info "Step 1: Uploading files to S3"

upload_to_s3 \
    "${PROJECT_ROOT}/pyspark_jobs/customer_analytics_etl.py" \
    "s3://${S3_SCRIPT_BUCKET}/pyspark_jobs/customer_analytics_etl.py"

upload_to_s3 \
    "${PROJECT_ROOT}/config/schema_mappings.json" \
    "s3://${S3_SCRIPT_BUCKET}/config/schema_mappings.json"

upload_to_s3 \
    "${PROJECT_ROOT}/config/emr_config.json" \
    "s3://${S3_SCRIPT_BUCKET}/config/emr_config.json"

# Step 2: Create cluster or use existing one
if [ -z "$EMR_CLUSTER_ID" ]; then
    print_info "Step 2: Creating new EMR cluster"
    EMR_CLUSTER_ID=$(create_emr_cluster)
else
    print_info "Step 2: Using existing cluster: $EMR_CLUSTER_ID"
    
    # Verify cluster exists and is in WAITING state
    cluster_state=$(aws emr describe-cluster \
        --cluster-id "$EMR_CLUSTER_ID" \
        --region "$EMR_REGION" \
        --query 'Cluster.Status.State' \
        --output text)
    
    if [ "$cluster_state" != "WAITING" ] && [ "$cluster_state" != "RUNNING" ]; then
        print_error "Cluster $EMR_CLUSTER_ID is not in WAITING or RUNNING state (current: $cluster_state)"
        exit 1
    fi
fi

# Step 3: Submit Spark job
print_info "Step 3: Submitting Spark job"
STEP_ID=$(submit_spark_job "$EMR_CLUSTER_ID")

# Step 4: Monitor job status (optional)
print_info "Step 4: Job submitted successfully"
print_info "========================================================"
print_info "EMR Cluster ID: $EMR_CLUSTER_ID"
print_info "Step ID: $STEP_ID"
print_info "========================================================"
print_info "Monitor job status with:"
print_info "  aws emr describe-step --cluster-id $EMR_CLUSTER_ID --step-id $STEP_ID --region $EMR_REGION"
print_info ""
print_info "View logs at:"
print_info "  s3://${S3_LOGS_BUCKET}/emr/$EMR_CLUSTER_ID/"
print_info ""
print_info "EMR Console:"
print_info "  https://${EMR_REGION}.console.aws.amazon.com/emr/home?region=${EMR_REGION}#/clusterDetails/${EMR_CLUSTER_ID}"
print_info "========================================================"

exit 0
