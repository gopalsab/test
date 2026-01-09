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
def create_spark_session(app_name="COBOL-Order-Processing-ETL"):
    """
    Initialize SparkSession - simplified for demo purposes.
    
    Args:
        app_name: Spark application name
        
    Returns:
        Configured SparkSession instance
    """
    spark = SparkSession.builder \
        .appName(app_name) \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    return spark


# ==============================================================================
# PARAGRAPH 1000-INITIALIZATION
# ==============================================================================
def initialization(output_path):
    """
    Initialize ETL process (COBOL: 1000-INITIALIZATION).
    
    COBOL DISPLAY replaced with print statements.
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
    
    Note: In PySpark, pricing rules are loaded with other files.
    This function provides logging for COBOL flow consistency.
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
def main_process(input_path=".", output_path="output", output_format="csv"):
    """
    Main ETL process (COBOL: 0000-MAIN-PROCESS).
    
    Executes COBOL paragraph flow:
        PERFORM 1000-INITIALIZATION
        PERFORM 2000-LOAD-PRICING-RULES
        PERFORM 3000-PROCESS-ORDERS UNTIL WS-EOF-ORDER
        PERFORM 4000-GENERATE-SUMMARY-REPORT
        PERFORM 9000-TERMINATION
        STOP RUN
    """
    try:
        # Create Spark session
        print("Creating Spark session...")
        spark = create_spark_session()
        print(f"✓ Spark session created: {spark.version}")
        print("")
        
        # PARAGRAPH 1000-INITIALIZATION
        processing_date, processing_time = initialization(output_path)
        
        # PARAGRAPH 2000-LOAD-PRICING-RULES
        load_pricing_rules(spark, input_path)
        
        # Read all input files
        print("READING INPUT FILES")
        print("-" * 80)
        data = read_all_input_files(spark, input_path)
        print(f"✓ Customer master records: {data['customers'].count()}")
        print(f"✓ Order transactions: {data['orders'].count()}")
        print(f"✓ Product catalog records: {data['products'].count()}")
        print(f"✓ Pricing rules: {data['pricing_rules'].count()}")
        print("")
        
        # PARAGRAPH 3000-PROCESS-ORDERS
        validated_orders, rejected_orders, orders_read_count = process_all_orders(
            data['orders'], data['customers'], data['products'],
            data['pricing_rules'], processing_date
        )
        
        # PARAGRAPH 4000-GENERATE-SUMMARY-REPORT (with writing outputs)
        print("GENERATING SUMMARY REPORT AND WRITING OUTPUTS")
        print("-" * 80)
        write_all_outputs(
            validated_orders, rejected_orders, orders_read_count,
            output_path, str(processing_date), processing_time, output_format
        )
        
        # PARAGRAPH 9000-TERMINATION
        termination(
            orders_read_count,
            validated_orders.count(),
            rejected_orders.count(),
            output_path
        )
        
        # Stop Spark session
        spark.stop()
        print("✓ Spark session stopped")
        print("\n✓ ETL PROCESS COMPLETED SUCCESSFULLY\n")
        
    except Exception as e:
        print(f"\n✗ ERROR: {str(e)}\n")
        sys.exit(1)


# ==============================================================================
# MAIN ENTRY POINT
# ==============================================================================
if __name__ == "__main__":
    """
    Main entry point for the ETL script.
    Can be run locally or submitted to a cluster.
    
    Usage:
        python3 order_processing_etl.py
    """
    print("\n" + "=" * 80)
    print(" " * 20 + "COBOL ORDER PROCESSING ETL")
    print(" " * 15 + "PySpark Migration - Demo Version")
    print("=" * 80 + "\n")
    
    # Run main process with default paths
    main_process()

