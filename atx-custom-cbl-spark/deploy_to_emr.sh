#!/bin/bash
################################################################################
# deploy_to_emr.sh - EMR Deployment Script for Order Processing ETL
#
# Purpose: Package and deploy the PySpark ETL to Amazon EMR
#
# Usage: ./deploy_to_emr.sh [EMR_CLUSTER_ID]
#
# Prerequisites:
# - AWS CLI configured with appropriate credentials
# - EMR cluster already running (or provide cluster ID)
# - S3 bucket created for storing scripts and data
################################################################################

set -e  # Exit on error

echo "================================================================================"
echo "Order Processing ETL - EMR Deployment"
echo "================================================================================"

# Configuration - UPDATE THESE VALUES FOR YOUR ENVIRONMENT
S3_BUCKET="${S3_BUCKET:-your-bucket}"  # Override with environment variable
S3_SCRIPT_PREFIX="emr-jobs/order-processing-etl"
S3_DATA_PREFIX="input-data/order-processing"
EMR_CLUSTER_ID="${1:-}"  # First argument or empty

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Files to deploy
SCRIPT_PATH="pyspark_etl/order_processing_etl.py"
INPUT_PATH="./source"

# Validate prerequisites
echo ""
echo "Step 1: Validating prerequisites..."

if ! command -v aws &> /dev/null; then
    echo -e "${RED}ERROR: AWS CLI not found${NC}"
    echo "Please install AWS CLI: https://aws.amazon.com/cli/"
    exit 1
fi
echo -e "${GREEN}✓${NC} AWS CLI found"

if [ ! -f "$SCRIPT_PATH" ]; then
    echo -e "${RED}ERROR: PySpark script not found: $SCRIPT_PATH${NC}"
    exit 1
fi
echo -e "${GREEN}✓${NC} PySpark script found"

if [ ! -d "$INPUT_PATH" ]; then
    echo -e "${RED}ERROR: Input data directory not found: $INPUT_PATH${NC}"
    exit 1
fi
echo -e "${GREEN}✓${NC} Input data directory found"

# Check S3 bucket configuration
if [ "$S3_BUCKET" = "your-bucket" ]; then
    echo -e "${YELLOW}WARNING: Using default S3 bucket name 'your-bucket'${NC}"
    echo "Please update S3_BUCKET variable in this script or set environment variable:"
    echo "  export S3_BUCKET=your-actual-bucket-name"
    echo ""
    read -p "Continue anyway? (y/N): " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Yy]$ ]]; then
        exit 1
    fi
fi

# Upload PySpark script to S3
echo ""
echo "Step 2: Uploading PySpark script to S3..."
S3_SCRIPT_PATH="s3://$S3_BUCKET/$S3_SCRIPT_PREFIX/order_processing_etl.py"
aws s3 cp "$SCRIPT_PATH" "$S3_SCRIPT_PATH"
echo -e "${GREEN}✓${NC} Script uploaded to: $S3_SCRIPT_PATH"

# Upload input data files to S3
echo ""
echo "Step 3: Uploading input data files to S3..."
S3_INPUT_PATH="s3://$S3_BUCKET/$S3_DATA_PREFIX"
aws s3 sync "$INPUT_PATH" "$S3_INPUT_PATH" --exclude "*" --include "*.DAT"
echo -e "${GREEN}✓${NC} Data files uploaded to: $S3_INPUT_PATH"

# Determine EMR cluster
echo ""
echo "Step 4: Determining EMR cluster..."
if [ -z "$EMR_CLUSTER_ID" ]; then
    echo -e "${YELLOW}No cluster ID provided. Listing available clusters...${NC}"
    echo ""
    aws emr list-clusters --active --output table
    echo ""
    read -p "Enter EMR Cluster ID (e.g., j-XXXXXXXXXXXXX): " EMR_CLUSTER_ID
fi

if [ -z "$EMR_CLUSTER_ID" ]; then
    echo -e "${RED}ERROR: No cluster ID provided${NC}"
    exit 1
fi

echo -e "${GREEN}✓${NC} Using cluster: $EMR_CLUSTER_ID"

# Validate cluster exists and is ready
echo ""
echo "Step 5: Validating cluster status..."
CLUSTER_STATE=$(aws emr describe-cluster --cluster-id "$EMR_CLUSTER_ID" --query 'Cluster.Status.State' --output text 2>/dev/null || echo "NOT_FOUND")

if [ "$CLUSTER_STATE" = "NOT_FOUND" ]; then
    echo -e "${RED}ERROR: Cluster $EMR_CLUSTER_ID not found${NC}"
    exit 1
elif [ "$CLUSTER_STATE" != "WAITING" ] && [ "$CLUSTER_STATE" != "RUNNING" ]; then
    echo -e "${RED}ERROR: Cluster is in $CLUSTER_STATE state (expected WAITING or RUNNING)${NC}"
    exit 1
fi
echo -e "${GREEN}✓${NC} Cluster state: $CLUSTER_STATE"

# Set output path
S3_OUTPUT_PATH="s3://$S3_BUCKET/output/order-processing/$(date +%Y%m%d_%H%M%S)"

# Submit EMR step
echo ""
echo "Step 6: Submitting EMR step..."
echo "  Script: $S3_SCRIPT_PATH"
echo "  Input:  $S3_INPUT_PATH"
echo "  Output: $S3_OUTPUT_PATH"
echo ""

STEP_ID=$(aws emr add-steps \
    --cluster-id "$EMR_CLUSTER_ID" \
    --steps Type=Spark,Name="Order Processing ETL",ActionOnFailure=CONTINUE,Args=[\
--deploy-mode,cluster,\
--conf,spark.sql.adaptive.enabled=true,\
--conf,spark.sql.adaptive.coalescePartitions.enabled=true,\
--conf,spark.sql.shuffle.partitions=200,\
"$S3_SCRIPT_PATH",\
--input-path,"$S3_INPUT_PATH",\
--output-path,"$S3_OUTPUT_PATH"\
] \
    --query 'StepIds[0]' \
    --output text)

if [ -z "$STEP_ID" ]; then
    echo -e "${RED}ERROR: Failed to submit EMR step${NC}"
    exit 1
fi

echo -e "${GREEN}✓${NC} Step submitted: $STEP_ID"

# Monitor step execution
echo ""
echo "Step 7: Monitoring step execution..."
echo "Press Ctrl+C to stop monitoring (step will continue running)"
echo ""

while true; do
    STEP_STATE=$(aws emr describe-step \
        --cluster-id "$EMR_CLUSTER_ID" \
        --step-id "$STEP_ID" \
        --query 'Step.Status.State' \
        --output text)
    
    TIMESTAMP=$(date +"%Y-%m-%d %H:%M:%S")
    
    case "$STEP_STATE" in
        "PENDING")
            echo "[$TIMESTAMP] Status: PENDING - Waiting for step to start..."
            ;;
        "RUNNING")
            echo "[$TIMESTAMP] Status: RUNNING - ETL in progress..."
            ;;
        "COMPLETED")
            echo ""
            echo -e "${GREEN}================================================================================"
            echo "EMR STEP COMPLETED SUCCESSFULLY"
            echo "================================================================================${NC}"
            echo ""
            echo "Output location: $S3_OUTPUT_PATH"
            echo ""
            echo "To download results:"
            echo "  aws s3 sync $S3_OUTPUT_PATH ./output-from-emr/"
            echo ""
            echo "To view summary report:"
            echo "  aws s3 cp $S3_OUTPUT_PATH/summary_report.txt -"
            exit 0
            ;;
        "FAILED"|"CANCELLED"|"INTERRUPTED")
            echo ""
            echo -e "${RED}================================================================================"
            echo "EMR STEP FAILED - Status: $STEP_STATE"
            echo "================================================================================${NC}"
            echo ""
            echo "To view logs:"
            echo "  aws emr describe-step --cluster-id $EMR_CLUSTER_ID --step-id $STEP_ID"
            echo ""
            echo "To view step logs from S3 (if logging enabled):"
            LOG_URI=$(aws emr describe-cluster --cluster-id "$EMR_CLUSTER_ID" --query 'Cluster.LogUri' --output text)
            if [ ! -z "$LOG_URI" ]; then
                echo "  aws s3 ls ${LOG_URI}steps/${STEP_ID}/"
            fi
            exit 1
            ;;
        *)
            echo "[$TIMESTAMP] Status: $STEP_STATE"
            ;;
    esac
    
    sleep 10
done
