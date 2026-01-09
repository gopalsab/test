#!/usr/bin/env python3
"""
COBOL Order Processing ETL - Main Orchestration Script
=======================================================
This script replicates the COBOL program A06ET01 (Customer Order Processing System)
by orchestrating the complete ETL workflow on Amazon EMR using PySpark.

COBOL Program Flow (paragraph 0000-MAIN-PROCESS):
    1000-INITIALIZATION
    2000-LOAD-PRICING-RULES
    3000-PROCESS-ORDERS (loop until EOF)
    4000-GENERATE-SUMMARY-REPORT
    9000-TERMINATION

Author: Migration Team
Date: 2026-01-09
"""

import argparse
import logging
import sys
from datetime import datetime
from pyspark.sql import SparkSession

# Import our custom modules
from data_readers import read_all_input_files
from business_logic import process_orders
from data_writers import write_all_outputs, write_audit_log


# ==============================================================================
# LOGGING CONFIGURATION
# ==============================================================================
def setup_logging():
    """
    Configure Python logging for ETL process.
    Replaces COBOL DISPLAY statements with structured logging.
    """
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler('order_processing_etl.log')
        ]
    )
    return logging.getLogger(__name__)


# ==============================================================================
# SPARK SESSION INITIALIZATION
# ==============================================================================
def create_spark_session(app_name: str = "COBOL-Order-Processing-ETL") -> SparkSession:
    """
    Initialize SparkSession with EMR-optimized configurations.
    
    EMR Configuration:
    - Adaptive query execution enabled
    - Executor memory and cores configured for cluster
    - Dynamic partition pruning enabled
    - Shuffle partitions optimized
    
    Args:
        app_name: Spark application name
        
    Returns:
        Configured SparkSession instance
    """
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.executor.memory", "4g") \
        .config("spark.executor.cores", "2") \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .getOrCreate()
    
    # Set log level to WARN to reduce verbosity
    spark.sparkContext.setLogLevel("WARN")
    
    return spark


# ==============================================================================
# PARAGRAPH 1000-INITIALIZATION
# ==============================================================================
def initialization(logger, output_path: str) -> tuple:
    """
    Initialize ETL process.
    
    COBOL Logic:
        DISPLAY 'STARTING ORDER PROCESSING ETL'
        ACCEPT WS-CURRENT-DATE FROM DATE YYYYMMDD
        ACCEPT WS-CURRENT-TIME FROM TIME
        OPEN INPUT/OUTPUT files
        PERFORM 1100-WRITE-AUDIT-LOG
        DISPLAY 'INITIALIZATION COMPLETE'
    
    Args:
        logger: Python logger instance
        output_path: Base output directory path
        
    Returns:
        Tuple of (processing_date, processing_time) in COBOL format
    """
    logger.info("=" * 80)
    logger.info("STARTING ORDER PROCESSING ETL")
    logger.info("=" * 80)
    
    # Get current date and time in COBOL format
    now = datetime.now()
    processing_date = now.strftime("%Y%m%d")  # YYYYMMDD
    processing_time = now.strftime("%H%M%S")  # HHMMSS
    
    logger.info(f"Processing Date: {processing_date}")
    logger.info(f"Processing Time: {processing_time}")
    
    # Write audit log (replaces COBOL 1100-WRITE-AUDIT-LOG)
    write_audit_log(
        f"PROCESS STARTED AT: {processing_date} {processing_time}",
        output_path,
        append=False  # Start new log file
    )
    
    logger.info("INITIALIZATION COMPLETE")
    logger.info("")
    
    return (int(processing_date), processing_time)


# ==============================================================================
# PARAGRAPH 2000-LOAD-PRICING-RULES
# ==============================================================================
def load_pricing_rules(spark: SparkSession, input_path: str, logger) -> None:
    """
    Load pricing rules for later use.
    
    COBOL Logic:
        DISPLAY 'LOADING PRICING RULES'
        MOVE ZERO TO WS-PRICING-RULE-COUNT
        PERFORM UNTIL WS-EOF-PRICE OR WS-PRICING-RULE-COUNT >= 100
            READ PRICING-RULES-FILE
            [load into table]
        END-PERFORM
        DISPLAY 'LOADED ' WS-PRICING-RULE-COUNT ' PRICING RULES'
    
    Note: In PySpark, we don't need to pre-load into memory table.
    The pricing rules DataFrame is passed directly to business logic.
    This function mainly provides logging for consistency with COBOL flow.
    
    Args:
        spark: SparkSession instance
        input_path: Input directory path
        logger: Python logger instance
    """
    logger.info("LOADING PRICING RULES")
    
    # Pricing rules are loaded in read_all_input_files()
    # This function exists for COBOL flow consistency
    
    logger.info("PRICING RULES READY FOR PROCESSING")
    logger.info("")


# ==============================================================================
# PARAGRAPH 3000-PROCESS-ORDERS (with 3100-VALIDATE-ORDER)
# ==============================================================================
def process_all_orders(orders_df, customers_df, products_df, pricing_rules_df,
                      processing_date: int, logger) -> tuple:
    """
    Process all orders through validation and calculation pipeline.
    
    COBOL Logic:
        PERFORM 3000-PROCESS-ORDERS UNTIL WS-EOF-ORDER
            READ ORDER-TRANS-FILE
            ADD 1 TO WS-ORDERS-READ
            PERFORM 3100-VALIDATE-ORDER
                3200-VALIDATE-CUSTOMER
                3300-VALIDATE-PRODUCT
                3400-VALIDATE-QUANTITY
                3500-CALCULATE-ORDER-TOTALS
                3600-CHECK-CREDIT-LIMIT
                3700-WRITE-VALIDATED-ORDER or 3800-WRITE-REJECTED-ORDER
            END-READ
        END-PERFORM
    
    Args:
        orders_df: DataFrame with order transactions
        customers_df: DataFrame with customer master records
        products_df: DataFrame with product catalog records
        pricing_rules_df: DataFrame with pricing rules
        processing_date: Current processing date
        logger: Python logger instance
        
    Returns:
        Tuple of (validated_orders_df, rejected_orders_df, orders_read_count)
    """
    logger.info("PROCESSING ORDERS")
    logger.info("-" * 80)
    
    # Count orders read (replaces WS-ORDERS-READ counter)
    orders_read_count = orders_df.count()
    logger.info(f"Total orders read: {orders_read_count}")
    
    # Process orders through validation pipeline (business_logic.process_orders)
    # This function implements all the validation paragraphs
    validated_orders, rejected_orders = process_orders(
        orders_df, customers_df, products_df, pricing_rules_df, processing_date
    )
    
    # Count results (replaces WS-ORDERS-VALIDATED and WS-ORDERS-REJECTED)
    orders_validated = validated_orders.count()
    orders_rejected = rejected_orders.count()
    
    logger.info(f"Orders validated: {orders_validated}")
    logger.info(f"Orders rejected: {orders_rejected}")
    logger.info("")
    
    return (validated_orders, rejected_orders, orders_read_count)


# ==============================================================================
# PARAGRAPH 9000-TERMINATION
# ==============================================================================
def termination(orders_read: int, orders_validated: int, orders_rejected: int,
               logger, output_path: str) -> None:
    """
    Terminate ETL process with final logging.
    
    COBOL Logic:
        CLOSE all files
        DISPLAY 'ORDER PROCESSING ETL COMPLETED'
        DISPLAY 'ORDERS READ: ' WS-ORDERS-READ
        DISPLAY 'ORDERS VALIDATED: ' WS-ORDERS-VALIDATED
        DISPLAY 'ORDERS REJECTED: ' WS-ORDERS-REJECTED
    
    Args:
        orders_read: Total orders read
        orders_validated: Total orders validated
        orders_rejected: Total orders rejected
        logger: Python logger instance
        output_path: Base output directory path
    """
    logger.info("=" * 80)
    logger.info("ORDER PROCESSING ETL COMPLETED")
    logger.info("=" * 80)
    logger.info(f"ORDERS READ: {orders_read}")
    logger.info(f"ORDERS VALIDATED: {orders_validated}")
    logger.info(f"ORDERS REJECTED: {orders_rejected}")
    logger.info("=" * 80)
    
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
def main_process(input_path: str, output_path: str, output_format: str = "csv"):
    """
    Main ETL process orchestration.
    
    Replicates COBOL paragraph 0000-MAIN-PROCESS:
        PERFORM 1000-INITIALIZATION
        PERFORM 2000-LOAD-PRICING-RULES
        PERFORM 3000-PROCESS-ORDERS UNTIL WS-EOF-ORDER
        PERFORM 4000-GENERATE-SUMMARY-REPORT
        PERFORM 9000-TERMINATION
        STOP RUN
    
    Args:
        input_path: Directory containing input files
        output_path: Directory for output files
        output_format: Format for validated orders ('csv' or 'parquet')
    """
    # Setup logging
    logger = setup_logging()
    
    try:
        # Create Spark session
        logger.info("Creating Spark session with EMR configuration...")
        spark = create_spark_session()
        logger.info(f"✓ Spark session created: {spark.version}")
        logger.info("")
        
        # PARAGRAPH 1000-INITIALIZATION
        processing_date, processing_time = initialization(logger, output_path)
        
        # PARAGRAPH 2000-LOAD-PRICING-RULES
        load_pricing_rules(spark, input_path, logger)
        
        # Read all input files
        logger.info("READING INPUT FILES")
        logger.info("-" * 80)
        try:
            data = read_all_input_files(spark, input_path)
            logger.info(f"✓ Customer master records: {data['customers'].count()}")
            logger.info(f"✓ Order transactions: {data['orders'].count()}")
            logger.info(f"✓ Product catalog records: {data['products'].count()}")
            logger.info(f"✓ Pricing rules: {data['pricing_rules'].count()}")
            logger.info("")
        except FileNotFoundError as e:
            logger.error(f"✗ Error reading input files: {str(e)}")
            logger.error("Please ensure all input files exist in the input directory")
            sys.exit(1)
        
        # PARAGRAPH 3000-PROCESS-ORDERS (with 3100-VALIDATE-ORDER)
        validated_orders, rejected_orders, orders_read_count = process_all_orders(
            data['orders'], data['customers'], data['products'],
            data['pricing_rules'], processing_date, logger
        )
        
        # PARAGRAPH 4000-GENERATE-SUMMARY-REPORT (combined with writing outputs)
        logger.info("GENERATING SUMMARY REPORT AND WRITING OUTPUTS")
        logger.info("-" * 80)
        write_all_outputs(
            validated_orders, rejected_orders, orders_read_count,
            output_path, str(processing_date), processing_time, output_format
        )
        
        # PARAGRAPH 9000-TERMINATION
        termination(
            orders_read_count,
            validated_orders.count(),
            rejected_orders.count(),
            logger,
            output_path
        )
        
        # Stop Spark session
        spark.stop()
        logger.info("✓ Spark session stopped")
        
        # Success exit
        logger.info("\n✓ ETL PROCESS COMPLETED SUCCESSFULLY\n")
        sys.exit(0)
        
    except Exception as e:
        logger.error(f"✗ FATAL ERROR: {str(e)}")
        logger.exception("Full exception details:")
        
        # Write error to audit log
        write_audit_log(
            f"PROCESS FAILED WITH ERROR: {str(e)}",
            output_path,
            append=True
        )
        
        # Error exit
        sys.exit(1)


# ==============================================================================
# COMMAND-LINE INTERFACE
# ==============================================================================
def parse_arguments():
    """
    Parse command-line arguments.
    
    Provides flexibility for different environments (local, EMR, etc.)
    """
    parser = argparse.ArgumentParser(
        description='COBOL Order Processing ETL - PySpark Migration',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='''
Examples:
  # Run with default paths (current directory)
  python3 order_processing_etl.py
  
  # Run with custom input/output paths
  python3 order_processing_etl.py --input-path /data/input --output-path /data/output
  
  # Generate Parquet output instead of CSV
  python3 order_processing_etl.py --output-format parquet
  
  # EMR deployment with S3 paths
  python3 order_processing_etl.py --input-path s3://bucket/input --output-path s3://bucket/output
        '''
    )
    
    parser.add_argument(
        '--input-path',
        type=str,
        default='.',
        help='Directory containing input files (CUSTMAST.DAT, ORDTRANS.DAT, etc.). Default: current directory'
    )
    
    parser.add_argument(
        '--output-path',
        type=str,
        default='output',
        help='Directory for output files. Default: ./output'
    )
    
    parser.add_argument(
        '--output-format',
        type=str,
        choices=['csv', 'parquet'],
        default='csv',
        help='Output format for validated orders. Default: csv'
    )
    
    return parser.parse_args()


# ==============================================================================
# MAIN ENTRY POINT
# ==============================================================================
if __name__ == "__main__":
    """
    Main entry point for the ETL script.
    
    This is executed when the script is run directly (not imported as module).
    Can be submitted to EMR using spark-submit or run locally.
    """
    # Parse command-line arguments
    args = parse_arguments()
    
    # Display startup banner
    print("\n" + "=" * 80)
    print(" " * 20 + "COBOL ORDER PROCESSING ETL")
    print(" " * 15 + "PySpark Migration to Amazon EMR")
    print("=" * 80 + "\n")
    
    # Run main process
    main_process(
        input_path=args.input_path,
        output_path=args.output_path,
        output_format=args.output_format
    )
