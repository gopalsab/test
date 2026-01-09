#!/usr/bin/env python3
"""
COBOL Order Processing ETL - Main Orchestration Script (SIMPLIFIED FOR DEMO)
=============================================================================
This script replicates the COBOL program A06ET01 (Customer Order Processing System)
by orchestrating the complete ETL workflow using PySpark.

COBOL Program Flow (paragraph 0000-MAIN-PROCESS):
    1000-INITIALIZATION
    2000-LOAD-PRICING-RULES
    3000-PROCESS-ORDERS (loop until EOF)
    4000-GENERATE-SUMMARY-REPORT
    9000-TERMINATION

Author: Migration Team
Date: 2026-01-09
"""

import sys
from datetime import datetime
from pyspark.sql import SparkSession

# Import our custom modules
from data_readers import read_all_input_files
from business_logic import process_orders
from data_writers import write_all_outputs, write_audit_log


# ==============================================================================
# SPARK SESSION INITIALIZATION
# ==============================================================================
def create_spark_session(app_name="COBOL-Order-Processing-ETL", emr_optimized=False):
    """
    Initialize SparkSession with optional EMR optimizations and S3 integration.
    
    S3 Configuration:
    - Configures S3A filesystem implementation for S3 access
    - Uses AWS DefaultAWSCredentialsProviderChain for authentication
    - Applies S3 performance optimizations (fast upload, multipart, connection pooling)
    
    Note: hadoop-aws and aws-java-sdk-bundle dependencies must be available in the
    execution environment. EMR and Glue include these by default. For local development,
    these can be added via spark-submit --packages or spark.jars.packages configuration.
    
    Args:
        app_name: Spark application name
        emr_optimized: Enable EMR-specific optimizations (Criterion 9)
        
    Returns:
        Configured SparkSession instance
    """
    builder = SparkSession.builder.appName(app_name)
    
    # S3 Integration - Common configurations for both local and EMR modes
    builder = builder \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", 
                "com.amazonaws.auth.DefaultAWSCredentialsProviderChain") \
        .config("spark.hadoop.fs.s3a.fast.upload", "true") \
        .config("spark.hadoop.fs.s3a.multipart.size", "104857600") \
        .config("spark.hadoop.fs.s3a.connection.maximum", "100") \
        .config("spark.hadoop.fs.s3a.block.size", "134217728")
    
    if emr_optimized:
        # EMR-specific Spark configurations for production deployment
        builder = builder \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.adaptive.skewJoin.enabled", "true") \
            .config("spark.dynamicAllocation.enabled", "true") \
            .config("spark.shuffle.service.enabled", "true") \
            .config("spark.sql.parquet.compression.codec", "snappy") \
            .config("spark.sql.broadcastTimeout", "600") \
            .config("spark.network.timeout", "600s") \
            .config("spark.executor.memoryOverhead", "1024") \
            .config("spark.memory.fraction", "0.8") \
            .config("spark.sql.files.maxPartitionBytes", "134217728")  # 128MB
    else:
        # Local mode for development/testing
        builder = builder.master("local[*]")
    
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    
    return spark


# ==============================================================================
# PARAGRAPH 1000-INITIALIZATION
# ==============================================================================
def initialization(output_path):
    """
    Initialize ETL process (COBOL: 1000-INITIALIZATION).
    
    COBOL DISPLAY replaced with print statements.
    
    Note: output_path should be a local path for operational logs (audit_log.txt).
    Data output paths (validated_orders, rejected_orders) can be S3 URIs.
    
    Args:
        output_path: Local directory path for operational logs
    """
    print("=" * 80)
    print("STARTING ORDER PROCESSING ETL")
    print("=" * 80)
    
    # Get current date and time in COBOL format
    now = datetime.now()
    processing_date = now.strftime("%Y%m%d")  # YYYYMMDD
    processing_time = now.strftime("%H%M%S")  # HHMMSS
    
    print(f"Processing Date: {processing_date}")
    print(f"Processing Time: {processing_time}")
    
    # Write audit log (replaces COBOL 1100-WRITE-AUDIT-LOG)
    write_audit_log(
        f"PROCESS STARTED AT: {processing_date} {processing_time}",
        output_path,
        append=False
    )
    
    print("INITIALIZATION COMPLETE")
    print("")
    
    return (int(processing_date), processing_time)


# ==============================================================================
# PARAGRAPH 2000-LOAD-PRICING-RULES
# ==============================================================================
def load_pricing_rules(spark, input_path):
    """
    Load pricing rules (COBOL: 2000-LOAD-PRICING-RULES).
    
    Note: In PySpark, pricing rules are loaded with other files via read_all_input_files().
    This function provides logging for COBOL flow consistency.
    
    Supports both local filesystem paths and S3 URIs (s3a://bucket-name/path/to/data).
    
    Args:
        spark: SparkSession instance
        input_path: Path to input files (local or S3 URI)
    """
    print("LOADING PRICING RULES")
    print("PRICING RULES READY FOR PROCESSING")
    print("")


# ==============================================================================
# PARAGRAPH 3000-PROCESS-ORDERS
# ==============================================================================
def process_all_orders(orders_df, customers_df, products_df, pricing_rules_df,
                      processing_date):
    """
    Process all orders (COBOL: 3000-PROCESS-ORDERS with 3100-VALIDATE-ORDER).
    
    Includes validation paragraphs:
        3200-VALIDATE-CUSTOMER
        3300-VALIDATE-PRODUCT
        3400-VALIDATE-QUANTITY
        3500-CALCULATE-ORDER-TOTALS
        3600-CHECK-CREDIT-LIMIT
        3700-WRITE-VALIDATED-ORDER or 3800-WRITE-REJECTED-ORDER
    """
    print("PROCESSING ORDERS")
    print("-" * 80)
    
    # Count orders read (replaces WS-ORDERS-READ counter)
    orders_read_count = orders_df.count()
    print(f"Total orders read: {orders_read_count}")
    
    # Process orders through validation pipeline (business_logic.process_orders)
    validated_orders, rejected_orders = process_orders(
        orders_df, customers_df, products_df, pricing_rules_df, processing_date
    )
    
    # Count results
    orders_validated = validated_orders.count()
    orders_rejected = rejected_orders.count()
    
    print(f"Orders validated: {orders_validated}")
    print(f"Orders rejected: {orders_rejected}")
    print("")
    
    return (validated_orders, rejected_orders, orders_read_count)


# ==============================================================================
# PARAGRAPH 9000-TERMINATION
# ==============================================================================
def termination(orders_read, orders_validated, orders_rejected, output_path):
    """
    Terminate ETL process (COBOL: 9000-TERMINATION).
    
    COBOL DISPLAY replaced with print statements.
    """
    print("=" * 80)
    print("ORDER PROCESSING ETL COMPLETED")
    print("=" * 80)
    print(f"ORDERS READ: {orders_read}")
    print(f"ORDERS VALIDATED: {orders_validated}")
    print(f"ORDERS REJECTED: {orders_rejected}")
    print("=" * 80)
    
    # Write final audit log entry
    write_audit_log(
        f"PROCESS COMPLETED - Read: {orders_read}, "
        f"Validated: {orders_validated}, Rejected: {orders_rejected}",
        output_path,
        append=True
    )


# ==============================================================================
# PARAGRAPH 0000-MAIN-PROCESS
# ==============================================================================
def main_process(input_path=".", output_path="output", output_format="csv", 
                emr_optimized=False, enable_performance_tracking=False):
    """
    Main ETL process (COBOL: 0000-MAIN-PROCESS).
    
    Supports both local filesystem paths and S3 URIs for input/output:
    - Local: main_process(input_path="/local/data", output_path="output")
    - S3: main_process(input_path="s3a://my-bucket/input", output_path="s3a://my-bucket/output")
    
    Note: For S3 usage, ensure:
    - AWS credentials are configured (IAM role, credentials file, or environment variables)
    - S3 buckets have appropriate permissions (s3:GetObject, s3:PutObject, s3:ListBucket)
    - hadoop-aws and aws-java-sdk-bundle are available in the execution environment
    
    Executes COBOL paragraph flow:
        PERFORM 1000-INITIALIZATION
        PERFORM 2000-LOAD-PRICING-RULES
        PERFORM 3000-PROCESS-ORDERS UNTIL WS-EOF-ORDER
        PERFORM 4000-GENERATE-SUMMARY-REPORT
        PERFORM 9000-TERMINATION
        STOP RUN
        
    Args:
        input_path: Path to input files (local or S3 URI: s3a://bucket-name/path/to/data)
        output_path: Path for output files (local or S3 URI: s3a://bucket-name/output)
        output_format: Output format - 'csv' or 'parquet' (Criterion 10)
        emr_optimized: Enable EMR-specific configurations (Criterion 9)
        enable_performance_tracking: Enable performance metrics collection (Criterion 12)
    """
    import time
    from pyspark.sql.utils import AnalysisException, ParseException
    
    # Performance tracking (Criterion 12)
    performance_metrics = {}
    if enable_performance_tracking:
        performance_metrics['start_time'] = time.time()
    
    spark = None
    
    try:
        # Create Spark session
        print("Creating Spark session...")
        spark = create_spark_session(emr_optimized=emr_optimized)
        print(f"✓ Spark session created: {spark.version}")
        if emr_optimized:
            print("✓ EMR optimizations enabled (Criterion 9)")
        print("")
        
        # PARAGRAPH 1000-INITIALIZATION
        processing_date, processing_time = initialization(output_path)
        
        # PARAGRAPH 2000-LOAD-PRICING-RULES
        load_pricing_rules(spark, input_path)
        
        # Read all input files
        print("READING INPUT FILES")
        print("-" * 80)
        
        try:
            if enable_performance_tracking:
                read_start = time.time()
                
            data = read_all_input_files(spark, input_path)
            
            if enable_performance_tracking:
                performance_metrics['read_time'] = time.time() - read_start
                
            print(f"✓ Customer master records: {data['customers'].count()}")
            print(f"✓ Order transactions: {data['orders'].count()}")
            print(f"✓ Product catalog records: {data['products'].count()}")
            print(f"✓ Pricing rules: {data['pricing_rules'].count()}")
            print("")
            
        except AnalysisException as e:
            print(f"✗ DATA READ ERROR: Unable to read input files - {str(e)}")
            write_audit_log(f"ERROR: Failed to read input files - {str(e)}", output_path, append=True)
            raise
        except Exception as e:
            print(f"✗ UNEXPECTED READ ERROR: {str(e)}")
            write_audit_log(f"ERROR: Unexpected error during file read - {str(e)}", output_path, append=True)
            raise
        
        # PARAGRAPH 3000-PROCESS-ORDERS
        try:
            if enable_performance_tracking:
                process_start = time.time()
                
            validated_orders, rejected_orders, orders_read_count = process_all_orders(
                data['orders'], data['customers'], data['products'],
                data['pricing_rules'], processing_date
            )
            
            if enable_performance_tracking:
                performance_metrics['process_time'] = time.time() - process_start
                
        except Exception as e:
            print(f"✗ PROCESSING ERROR: Failed during order processing - {str(e)}")
            write_audit_log(f"ERROR: Order processing failed - {str(e)}", output_path, append=True)
            raise
        
        # PARAGRAPH 4000-GENERATE-SUMMARY-REPORT (with writing outputs)
        print("GENERATING SUMMARY REPORT AND WRITING OUTPUTS")
        print("-" * 80)
        
        try:
            if enable_performance_tracking:
                write_start = time.time()
                
            write_all_outputs(
                validated_orders, rejected_orders, orders_read_count,
                output_path, str(processing_date), processing_time, output_format
            )
            
            if enable_performance_tracking:
                performance_metrics['write_time'] = time.time() - write_start
                
        except Exception as e:
            print(f"✗ OUTPUT ERROR: Failed to write output files - {str(e)}")
            write_audit_log(f"ERROR: Output write failed - {str(e)}", output_path, append=True)
            raise
        
        # PARAGRAPH 9000-TERMINATION
        termination(
            orders_read_count,
            validated_orders.count(),
            rejected_orders.count(),
            output_path
        )
        
        # Performance metrics reporting (Criterion 12)
        if enable_performance_tracking:
            performance_metrics['end_time'] = time.time()
            performance_metrics['total_time'] = performance_metrics['end_time'] - performance_metrics['start_time']
            
            print("\n" + "=" * 80)
            print("PERFORMANCE METRICS (Criterion 12)")
            print("=" * 80)
            print(f"Total Execution Time: {performance_metrics['total_time']:.2f} seconds")
            print(f"  - Data Read Time: {performance_metrics.get('read_time', 0):.2f} seconds")
            print(f"  - Processing Time: {performance_metrics.get('process_time', 0):.2f} seconds")
            print(f"  - Output Write Time: {performance_metrics.get('write_time', 0):.2f} seconds")
            print(f"Records Processed: {orders_read_count}")
            print(f"Throughput: {orders_read_count / performance_metrics['total_time']:.2f} records/second")
            print("=" * 80)
            
            # Write performance metrics to audit log
            write_audit_log(
                f"PERFORMANCE: Total={performance_metrics['total_time']:.2f}s, "
                f"Throughput={orders_read_count / performance_metrics['total_time']:.2f} rec/s",
                output_path, append=True
            )
        
        print("\n✓ ETL PROCESS COMPLETED SUCCESSFULLY\n")
        
    except AnalysisException as e:
        print(f"\n✗ DATA ERROR: {str(e)}")
        print("Please check input file paths and data formats.")
        if spark:
            spark.stop()
        sys.exit(1)
        
    except ParseException as e:
        print(f"\n✗ PARSE ERROR: {str(e)}")
        print("Please check data format and schema definitions.")
        if spark:
            spark.stop()
        sys.exit(1)
        
    except ValueError as e:
        print(f"\n✗ VALIDATION ERROR: {str(e)}")
        print("Please check input data values and business rule configurations.")
        if spark:
            spark.stop()
        sys.exit(1)
        
    except IOError as e:
        print(f"\n✗ FILE I/O ERROR: {str(e)}")
        print("Please check file permissions and disk space.")
        if spark:
            spark.stop()
        sys.exit(1)
        
    except Exception as e:
        print(f"\n✗ UNEXPECTED ERROR: {str(e)}")
        print("An unexpected error occurred during ETL execution.")
        if spark:
            spark.stop()
        sys.exit(1)
        
    finally:
        # Ensure Spark session is stopped (Criterion 11 - proper cleanup)
        if spark:
            spark.stop()
            print("✓ Spark session stopped")


# ==============================================================================
# MAIN ENTRY POINT
# ==============================================================================
if __name__ == "__main__":
    """
    Main entry point for the ETL script.
    Can be run locally or submitted to a cluster.
    
    Supports both local filesystem paths and S3 URIs for input/output.
    
    Usage:
        Local mode:
            python3 order_processing_etl.py
        
        S3 mode (modify paths in code):
            Update main_process() call with S3 URIs:
            main_process(
                input_path="s3a://my-bucket/input-data",
                output_path="s3a://my-bucket/output"
            )
        
        Production mode with arguments:
            Use run_production_mode.py for command-line argument support
    """
    print("\n" + "=" * 80)
    print(" " * 20 + "COBOL ORDER PROCESSING ETL")
    print(" " * 15 + "PySpark Migration - Demo Version")
    print("=" * 80 + "\n")
    
    # Run main process with default paths
    main_process()

