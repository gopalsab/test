# EMR Deployment Guide

## Prerequisites
- AWS Account with EMR permissions
- S3 bucket for input/output data
- IAM role for EMR with S3 access

## Step 1: Upload Files to S3
```bash
aws s3 cp CUSTMAST.DAT s3://your-bucket/input/
aws s3 cp ORDTRANS.DAT s3://your-bucket/input/
aws s3 cp PRODCAT.DAT s3://your-bucket/input/
aws s3 cp PRICERULE.DAT s3://your-bucket/input/

# Upload Python scripts
aws s3 cp order_processing_etl.py s3://your-bucket/scripts/
aws s3 cp schemas.py s3://your-bucket/scripts/
aws s3 cp config.py s3://your-bucket/scripts/
# ... (upload all .py files)
```

## Step 2: Create EMR Cluster
```bash
aws emr create-cluster \
  --name "Order Processing ETL" \
  --release-label emr-6.10.0 \
  --applications Name=Spark \
  --ec2-attributes KeyName=your-key-pair \
  --instance-type m5.xlarge \
  --instance-count 3 \
  --use-default-roles \
  --configurations file://emr_config.json
```

## Step 3: Submit Spark Job
```bash
aws emr add-steps \
  --cluster-id j-XXXXXXXXXXXXX \
  --steps Type=Spark,Name="Order Processing",ActionOnFailure=CONTINUE,\
Args=[--deploy-mode,cluster,\
--master,yarn,\
--executor-memory,4g,\
--executor-cores,2,\
--py-files,s3://your-bucket/scripts/schemas.py,s3://your-bucket/scripts/config.py,...,\
s3://your-bucket/scripts/order_processing_etl.py,\
--customer-master,s3://your-bucket/input/CUSTMAST.DAT,\
--order-transactions,s3://your-bucket/input/ORDTRANS.DAT,\
--validated-orders,s3://your-bucket/output/validated_orders]
```

## Step 4: Monitor Execution
```bash
# Check step status
aws emr describe-step --cluster-id j-XXXXXXXXXXXXX --step-id s-XXXXXXXXXXXXX

# View Spark UI
# Access through EMR console or SSH tunnel
```

## Step 5: Retrieve Results
```bash
aws s3 ls s3://your-bucket/output/validated_orders/
aws s3 cp s3://your-bucket/output/summary_report/ ./results/ --recursive
```

## Instance Type Recommendations
- **Small datasets (<1GB)**: m5.large, 2-3 instances
- **Medium datasets (1-10GB)**: m5.xlarge, 3-5 instances
- **Large datasets (>10GB)**: m5.2xlarge, 5-10 instances

## Troubleshooting
- Check CloudWatch logs for application errors
- Verify S3 paths and IAM permissions
- Review Spark UI for performance bottlenecks
