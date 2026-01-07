#!/usr/bin/env python3
"""
Order Processing ETL - COBOL to PySpark Migration
A06ET01 - Customer Order Processing System

This script migrates COBOL batch ETL process to PySpark on Amazon EMR.
Processes customer orders, validates data, calculates totals, applies
business rules, and generates reports.

Original COBOL: code_2026_01_07T17_43_50..cobol
Migration Date: 2026-01-07
"""

import sys
import argparse
import logging
from datetime import datetime
from decimal import Decimal
from typing import Dict, Tuple

# PySpark imports
try:
    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.types import *
    from pyspark import StorageLevel
except ImportError as e:
    print(f"ERROR: PySpark not available: {e}")
    print("This script requires PySpark. Install with: pip install pyspark")
    sys.exit(1)

# Local imports
try:
    from schemas import (
        customer_master_schema,
        order_transaction_schema,
        product_catalog_schema,
        pricing_rules_schema,
        validated_order_schema,
        rejected_order_schema,
        summary_report_schema,
        audit_log_schema
    )
    from config import (
        SPARK_CONFIG,
        EMR_CONFIG,
        DEFAULT_INPUT_PATHS,
        DEFAULT_OUTPUT_PATHS,
        LOCAL_INPUT_PATHS,
        LOCAL_OUTPUT_PATHS,
        PROCESSING_CONFIG,
        CUSTOMER_STATUS_ACTIVE,
        PRODUCT_STATUS_ACTIVE,
        REJECTION_CODES
    )
    from file_parsers import (
        parse_customer_master_file,
        parse_order_transaction_file,
        parse_product_catalog_file,
        parse_pricing_rules_file,
        validate_dataframe,
        log_dataframe_stats
    )
    from validation_rules import (
        perform_validation_pipeline,
        get_rejection_statistics
    )
    from calculations import (
        perform_calculation_pipeline,
        check_credit_limit,
        classify_orders
    )
    from aggregations import (
        generate_summary_statistics
    )
    from output_writers import (
        write_validated_orders,
        write_rejected_orders,
        write_summary_report,
        write_audit_log
    )
except ImportError as e:
    print(f"ERROR: Failed to import local modules: {e}")
    print("Ensure schemas.py, config.py, file_parsers.py, and validation_rules.py are in the same directory")
    sys.exit(1)


# ============================================================================
# LOGGING SETUP
# ============================================================================

def setup_logging(log_level: str = "INFO") -> logging.Logger:
    """
    Configure logging for the ETL process
    Replaces COBOL DISPLAY statements with structured logging
    
    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
    
    Returns:
        Configured logger instance
    """
    # Configure logging format
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
        handlers=[
            logging.StreamHandler(sys.stdout)
        ]
    )
    
    logger = logging.getLogger('order_processing_etl')
    logger.info("=" * 80)
    logger.info("COBOL A06ET01 - Order Processing ETL Migration to PySpark")
    logger.info("=" * 80)
    
    return logger


# ============================================================================
# SPARK SESSION INITIALIZATION
# ============================================================================

def create_spark_session(app_name: str = None, local_mode: bool = False) -> SparkSession:
    """
    Initialize SparkSession with EMR-optimized configuration
    Equivalent to COBOL IDENTIFICATION DIVISION and ENVIRONMENT DIVISION
    
    Args:
        app_name: Application name for Spark UI
        local_mode: If True, run in local mode for testing
    
    Returns:
        Configured SparkSession
    """
    if app_name is None:
        app_name = EMR_CONFIG["app_name"]
    
    logger = logging.getLogger('order_processing_etl')
    logger.info(f"Initializing SparkSession: {app_name}")
    
    # Build SparkSession with configuration
    builder = SparkSession.builder.appName(app_name)
    
    # Apply Spark configuration settings
    for key, value in SPARK_CONFIG.items():
        builder = builder.config(key, value)
    
    # Apply EMR configuration if not in local mode
    if not local_mode:
        builder = builder.config("spark.executor.memory", EMR_CONFIG["executor_memory"])
        builder = builder.config("spark.executor.cores", EMR_CONFIG["executor_cores"])
        builder = builder.config("spark.driver.memory", EMR_CONFIG["driver_memory"])
        builder = builder.config("spark.driver.cores", EMR_CONFIG["driver_cores"])
        logger.info(f"EMR Configuration: executor_memory={EMR_CONFIG['executor_memory']}, "
                   f"executor_cores={EMR_CONFIG['executor_cores']}")
    else:
        # Local mode configuration
        builder = builder.master("local[*]")
        logger.info("Running in LOCAL mode for testing")
    
    # Create SparkSession
    spark = builder.getOrCreate()
    
    # Log Spark version and configuration
    logger.info(f"Spark Version: {spark.version}")
    logger.info(f"Adaptive Query Execution: {spark.conf.get('spark.sql.adaptive.enabled')}")
    logger.info("SparkSession initialized successfully")
    
    return spark


# ============================================================================
# COMMAND-LINE ARGUMENT PARSING
# ============================================================================

def parse_arguments() -> argparse.Namespace:
    """
    Parse command-line arguments for input/output paths and configuration
    Replaces COBOL JCL parameter passing
    
    Returns:
        Parsed command-line arguments
    """
    parser = argparse.ArgumentParser(
        description='COBOL A06ET01 Order Processing ETL - PySpark Migration',
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    
    # Input file paths
    input_group = parser.add_argument_group('Input File Paths')
    input_group.add_argument(
        '--customer-master',
        type=str,
        help='Path to customer master file (CUSTMAST.DAT)'
    )
    input_group.add_argument(
        '--order-transactions',
        type=str,
        help='Path to order transactions file (ORDTRANS.DAT)'
    )
    input_group.add_argument(
        '--product-catalog',
        type=str,
        help='Path to product catalog file (PRODCAT.DAT)'
    )
    input_group.add_argument(
        '--pricing-rules',
        type=str,
        help='Path to pricing rules file (PRICERULE.DAT)'
    )
    
    # Output file paths
    output_group = parser.add_argument_group('Output File Paths')
    output_group.add_argument(
        '--validated-orders',
        type=str,
        help='Output path for validated orders'
    )
    output_group.add_argument(
        '--rejected-orders',
        type=str,
        help='Output path for rejected orders'
    )
    output_group.add_argument(
        '--summary-report',
        type=str,
        help='Output path for summary report'
    )
    output_group.add_argument(
        '--audit-log',
        type=str,
        help='Output path for audit log'
    )
    
    # Processing options
    processing_group = parser.add_argument_group('Processing Options')
    processing_group.add_argument(
        '--local-mode',
        action='store_true',
        help='Run in local mode for testing (not on EMR)'
    )
    processing_group.add_argument(
        '--log-level',
        type=str,
        default='INFO',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'],
        help='Logging level'
    )
    processing_group.add_argument(
        '--output-format',
        type=str,
        default='parquet',
        choices=['parquet', 'csv'],
        help='Output file format'
    )
    
    return parser.parse_args()


# ============================================================================
# DATA INGESTION FUNCTIONS (Step 3 - To be implemented)
# ============================================================================

def read_customer_master(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read customer master file
    COBOL: CUSTOMER-MASTER-FILE with INDEXED organization, RANDOM access
    
    Args:
        spark: SparkSession instance
        file_path: Path to customer master file
    
    Returns:
        DataFrame with customer master data
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info(f"Reading customer master file: {file_path}")
    
    try:
        # Parse fixed-width format file
        df = parse_customer_master_file(spark, file_path, customer_master_schema)
        
        # Validate DataFrame
        validate_dataframe(df, customer_master_schema, "CUSTOMER-MASTER-FILE")
        
        # Log record count
        record_count = log_dataframe_stats(df, "CUSTOMER-MASTER-FILE", logger)
        
        # Cache for frequent lookups (indexed access pattern)
        if PROCESSING_CONFIG.get('cache_customer_data', True):
            df = df.persist(StorageLevel.MEMORY_AND_DISK)
            logger.info("  Customer data cached for indexed lookups")
        
        # Log sample records for verification
        logger.info("  Sample customer records:")
        df.show(3, truncate=False)
        
        return df
        
    except Exception as e:
        logger.error(f"ERROR reading customer master file: {str(e)}")
        raise


def read_order_transactions(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read order transactions file
    COBOL: ORDER-TRANS-FILE with SEQUENTIAL organization
    
    Args:
        spark: SparkSession instance
        file_path: Path to order transactions file
    
    Returns:
        DataFrame with order transaction data
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info(f"Reading order transactions file: {file_path}")
    
    try:
        # Parse fixed-width format file
        df = parse_order_transaction_file(spark, file_path, order_transaction_schema)
        
        # Validate DataFrame
        validate_dataframe(df, order_transaction_schema, "ORDER-TRANS-FILE")
        
        # Log record count (equivalent to WS-ORDERS-READ counter)
        record_count = log_dataframe_stats(df, "ORDER-TRANS-FILE", logger)
        
        # Log sample records for verification
        logger.info("  Sample order transaction records:")
        df.show(3, truncate=False)
        
        return df
        
    except Exception as e:
        logger.error(f"ERROR reading order transactions file: {str(e)}")
        raise


def read_product_catalog(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read product catalog file
    COBOL: PRODUCT-CATALOG-FILE with INDEXED organization, RANDOM access
    
    Args:
        spark: SparkSession instance
        file_path: Path to product catalog file
    
    Returns:
        DataFrame with product catalog data
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info(f"Reading product catalog file: {file_path}")
    
    try:
        # Parse fixed-width format file
        df = parse_product_catalog_file(spark, file_path, product_catalog_schema)
        
        # Validate DataFrame
        validate_dataframe(df, product_catalog_schema, "PRODUCT-CATALOG-FILE")
        
        # Log record count
        record_count = log_dataframe_stats(df, "PRODUCT-CATALOG-FILE", logger)
        
        # Cache for frequent lookups (indexed access pattern)
        if PROCESSING_CONFIG.get('cache_product_data', True):
            df = df.persist(StorageLevel.MEMORY_AND_DISK)
            logger.info("  Product data cached for indexed lookups")
        
        # Log sample records for verification
        logger.info("  Sample product catalog records:")
        df.show(3, truncate=False)
        
        return df
        
    except Exception as e:
        logger.error(f"ERROR reading product catalog file: {str(e)}")
        raise


def read_pricing_rules(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read pricing rules file
    COBOL: PRICING-RULES-FILE with SEQUENTIAL organization
    Replaces WS-PRICING-RULE-TABLE OCCURS 100 TIMES
    
    Args:
        spark: SparkSession instance
        file_path: Path to pricing rules file
    
    Returns:
        DataFrame with pricing rules data
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info(f"Reading pricing rules file: {file_path}")
    
    try:
        # Parse fixed-width format file
        df = parse_pricing_rules_file(spark, file_path, pricing_rules_schema)
        
        # Validate DataFrame
        validate_dataframe(df, pricing_rules_schema, "PRICING-RULES-FILE")
        
        # Log record count (equivalent to WS-PRICING-RULE-COUNT)
        record_count = log_dataframe_stats(df, "PRICING-RULES-FILE", logger)
        
        # Cache pricing rules for efficient access
        if PROCESSING_CONFIG.get('cache_pricing_rules', True):
            df = df.persist(StorageLevel.MEMORY_AND_DISK)
            logger.info("  Pricing rules cached for efficient lookup")
        
        # Log sample records for verification
        logger.info("  Sample pricing rules records:")
        df.show(3, truncate=False)
        
        return df
        
    except Exception as e:
        logger.error(f"ERROR reading pricing rules file: {str(e)}")
        raise


# ============================================================================
# MAIN ETL PROCESS
# ============================================================================

def main():
    """
    Main ETL process - orchestrates the entire order processing workflow
    Equivalent to COBOL 0000-MAIN-PROCESS paragraph
    """
    # Parse command-line arguments
    args = parse_arguments()
    
    # Setup logging
    logger = setup_logging(args.log_level)
    
    # Record start time (equivalent to COBOL ACCEPT WS-CURRENT-DATE/TIME)
    start_time = datetime.now()
    logger.info(f"STARTING ORDER PROCESSING ETL at {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
    
    # Initialize SparkSession
    spark = None
    
    try:
        # 1000-INITIALIZATION (COBOL paragraph equivalent)
        logger.info("=" * 80)
        logger.info("Phase 1: INITIALIZATION")
        logger.info("=" * 80)
        
        spark = create_spark_session(local_mode=args.local_mode)
        
        # Determine input/output paths
        if args.local_mode:
            input_paths = LOCAL_INPUT_PATHS.copy()
            output_paths = LOCAL_OUTPUT_PATHS.copy()
        else:
            input_paths = DEFAULT_INPUT_PATHS.copy()
            output_paths = DEFAULT_OUTPUT_PATHS.copy()
        
        # Override with command-line arguments if provided
        if args.customer_master:
            input_paths['customer_master'] = args.customer_master
        if args.order_transactions:
            input_paths['order_transactions'] = args.order_transactions
        if args.product_catalog:
            input_paths['product_catalog'] = args.product_catalog
        if args.pricing_rules:
            input_paths['pricing_rules'] = args.pricing_rules
        
        if args.validated_orders:
            output_paths['validated_orders'] = args.validated_orders
        if args.rejected_orders:
            output_paths['rejected_orders'] = args.rejected_orders
        if args.summary_report:
            output_paths['summary_report'] = args.summary_report
        if args.audit_log:
            output_paths['audit_log'] = args.audit_log
        
        logger.info("Input/Output paths configured:")
        logger.info(f"  Input paths: {input_paths}")
        logger.info(f"  Output paths: {output_paths}")
        
        # 2000-LOAD-PRICING-RULES (COBOL paragraph - implemented in Step 3)
        logger.info("=" * 80)
        logger.info("Phase 2: LOAD PRICING RULES")
        logger.info("=" * 80)
        pricing_rules_df = read_pricing_rules(spark, input_paths['pricing_rules'])
        
        # 3000-PROCESS-ORDERS (COBOL paragraph - data loading implemented in Step 3)
        logger.info("=" * 80)
        logger.info("Phase 3: LOAD INPUT DATA")
        logger.info("=" * 80)
        customer_df = read_customer_master(spark, input_paths['customer_master'])
        orders_df = read_order_transactions(spark, input_paths['order_transactions'])
        products_df = read_product_catalog(spark, input_paths['product_catalog'])
        
        logger.info("=" * 80)
        logger.info("All input files loaded successfully")
        logger.info(f"  Customers: {customer_df.count():,}")
        logger.info(f"  Orders: {orders_df.count():,}")
        logger.info(f"  Products: {products_df.count():,}")
        logger.info(f"  Pricing Rules: {pricing_rules_df.count():,}")
        logger.info("=" * 80)
        
        # Validation logic - Step 4 implemented
        logger.info("=" * 80)
        logger.info("Phase 4: VALIDATE ORDERS")
        logger.info("=" * 80)
        validated_df = perform_validation_pipeline(orders_df, customer_df, products_df)
        
        # Get rejection statistics
        rejection_stats = get_rejection_statistics(validated_df)
        
        # Separate rejected orders from validation
        processing_date = F.lit(F.date_format(F.current_date(), "yyyyMMdd").cast("int"))
        rejected_from_validation = validated_df.filter(F.col("is_valid") == False).select(
            F.col("order_id"),
            F.col("customer_id"),
            F.col("rejection_code"),
            F.col("rejection_reason"),
            processing_date.alias("processing_date")
        )
        
        # Calculation logic - Steps 5-6 implemented
        logger.info("=" * 80)
        logger.info("Phase 5: CALCULATE ORDERS AND CHECK CREDIT LIMITS")
        logger.info("=" * 80)
        calculated_df = perform_calculation_pipeline(validated_df, pricing_rules_df)
        calculated_df = check_credit_limit(calculated_df)
        
        # Classify orders - Step 6 implemented
        logger.info("=" * 80)
        logger.info("Phase 6: CLASSIFY ORDERS")
        logger.info("=" * 80)
        validated_orders, rejected_orders = classify_orders(calculated_df, rejected_from_validation)
        
        # Aggregation - Step 7 implemented
        logger.info("=" * 80)
        logger.info("Phase 7: GENERATE SUMMARY STATISTICS")
        logger.info("=" * 80)
        summary_stats = generate_summary_statistics(orders_df, validated_orders, rejected_orders)
        
        # Output - Step 8 implemented
        logger.info("=" * 80)
        logger.info("Phase 8: WRITE OUTPUT FILES")
        logger.info("=" * 80)
        output_format = args.output_format if hasattr(args, 'output_format') else 'parquet'
        write_validated_orders(validated_orders, output_paths['validated_orders'], output_format)
        write_rejected_orders(rejected_orders, output_paths['rejected_orders'], output_format)
        write_summary_report(spark, summary_stats, output_paths['summary_report'])
        
        # 4000-GENERATE-SUMMARY-REPORT (COBOL paragraph - to be implemented in Step 7)
        logger.info("=" * 80)
        logger.info("Phase 4: GENERATE SUMMARY REPORT")
        logger.info("=" * 80)
        # Summary aggregation logic to be implemented
        
        # 9000-TERMINATION (COBOL paragraph equivalent)
        logger.info("=" * 80)
        logger.info("Phase 9: TERMINATION")
        logger.info("=" * 80)
        
        # Write audit log
        write_audit_log(spark, start_time, datetime.now(), summary_stats, 
                       output_paths['audit_log'], "SUCCESS")
        
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()
        
        logger.info("ORDER PROCESSING ETL COMPLETED SUCCESSFULLY")
        logger.info(f"Start Time: {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info(f"End Time: {end_time.strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info(f"Duration: {duration:.2f} seconds")
        logger.info("=" * 80)
        
        return 0  # Success
        
    except Exception as e:
        logger.error("=" * 80)
        logger.error("FATAL ERROR IN ORDER PROCESSING ETL")
        logger.error("=" * 80)
        logger.error(f"Error Type: {type(e).__name__}")
        logger.error(f"Error Message: {str(e)}")
        logger.error("Stack trace:", exc_info=True)
        
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()
        logger.error(f"Failed after {duration:.2f} seconds")
        
        return 1  # Failure
        
    finally:
        # Cleanup: Stop SparkSession (equivalent to COBOL CLOSE statements)
        if spark is not None:
            logger.info("Stopping SparkSession...")
            spark.stop()
            logger.info("SparkSession stopped successfully")


# ============================================================================
# ENTRY POINT
# ============================================================================

if __name__ == "__main__":
    sys.exit(main())
