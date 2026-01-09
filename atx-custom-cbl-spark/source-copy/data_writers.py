"""
PySpark Data Writer Module for COBOL ETL Migration
===================================================
This module implements write operations to replace COBOL WRITE statements,
generating validated orders, rejected orders, and summary reports in CSV/Parquet
formats suitable for Amazon EMR processing.

COBOL Output Files:
- VALIDORD.OUT → validated_orders.csv/parquet
- REJECTORD.OUT → rejected_orders.csv
- SUMMARY.RPT → summary_report.txt
- AUDIT.LOG → audit_log.txt

Author: Migration Team
Date: 2026-01-09
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, sum as spark_sum, lit
from datetime import datetime
import os


# ==============================================================================
# WRITE VALIDATED ORDERS (Replaces COBOL 3700-WRITE-VALIDATED-ORDER)
# ==============================================================================
def write_validated_orders(validated_df: DataFrame, output_path: str,
                           format: str = "csv") -> None:
    """
    Write validated orders to CSV or Parquet format.
    
    COBOL Logic (paragraph 3700-WRITE-VALIDATED-ORDER):
        MOVE OT-ORDER-ID TO VO-ORDER-ID
        MOVE OT-CUSTOMER-ID TO VO-CUSTOMER-ID
        MOVE CM-CUSTOMER-NAME TO VO-CUSTOMER-NAME
        MOVE OT-PRODUCT-ID TO VO-PRODUCT-ID
        MOVE PC-PRODUCT-NAME TO VO-PRODUCT-NAME
        MOVE OT-QUANTITY TO VO-QUANTITY
        MOVE PC-BASE-PRICE TO VO-UNIT-PRICE
        MOVE WS-SUBTOTAL TO VO-SUBTOTAL
        MOVE WS-DISCOUNT-AMOUNT TO VO-DISCOUNT-AMOUNT
        MOVE WS-TAX-AMOUNT TO VO-TAX-AMOUNT
        MOVE WS-TOTAL-AMOUNT TO VO-TOTAL-AMOUNT
        MOVE WS-PROFIT-MARGIN TO VO-PROFIT-MARGIN
        MOVE WS-CURRENT-DATE TO VO-PROCESSING-DATE
        WRITE VALIDATED-ORDER-RECORD
    
    Schema: VALIDATED-ORDER-RECORD (13 fields)
    - order_id, customer_id, customer_name, product_id, product_name,
      quantity, unit_price, subtotal, discount_amount, tax_amount,
      total_amount, profit_margin, processing_date
    
    Args:
        validated_df: DataFrame with validated order records
        output_path: Base output directory path
        format: Output format - 'csv' or 'parquet' (default: 'csv')
    """
    # Create output directory if it doesn't exist
    output_dir = os.path.join(output_path, "validated_orders")
    
    # Select and order columns to match VALIDATED-ORDER-RECORD layout
    output_df = validated_df.select(
        col("order_id"),
        col("customer_id"),
        col("customer_name"),
        col("product_id"),
        col("product_name"),
        col("quantity"),
        col("unit_price"),
        col("subtotal"),
        col("discount_amount"),
        col("tax_amount"),
        col("total_amount"),
        col("profit_margin"),
        col("processing_date")
    )
    
    # Write to output with appropriate format
    if format.lower() == "parquet":
        # Parquet format with snappy compression for EMR optimization
        output_df.coalesce(1).write \
            .mode("overwrite") \
            .option("compression", "snappy") \
            .parquet(output_dir)
    else:
        # CSV format with header and gzip compression
        output_df.coalesce(1).write \
            .mode("overwrite") \
            .option("header", "true") \
            .option("compression", "gzip") \
            .csv(output_dir)
    
    print(f"✓ Validated orders written to: {output_dir} (format: {format})")


# ==============================================================================
# WRITE REJECTED ORDERS (Replaces COBOL 3800-WRITE-REJECTED-ORDER)
# ==============================================================================
def write_rejected_orders(rejected_df: DataFrame, output_path: str) -> None:
    """
    Write rejected orders to CSV format.
    
    COBOL Logic (paragraph 3800-WRITE-REJECTED-ORDER):
        MOVE OT-ORDER-ID TO RO-ORDER-ID
        MOVE OT-CUSTOMER-ID TO RO-CUSTOMER-ID
        MOVE WS-CURRENT-DATE TO RO-PROCESSING-DATE
        [rejection_code and rejection_reason already set by validation logic]
        WRITE REJECTED-ORDER-RECORD
    
    Schema: REJECTED-ORDER-RECORD (5 fields)
    - order_id, customer_id, rejection_code, rejection_reason, processing_date
    
    Args:
        rejected_df: DataFrame with rejected order records
        output_path: Base output directory path
    """
    # Create output directory if it doesn't exist
    output_dir = os.path.join(output_path, "rejected_orders")
    
    # Select and order columns to match REJECTED-ORDER-RECORD layout
    output_df = rejected_df.select(
        col("order_id"),
        col("customer_id"),
        col("rejection_code"),
        col("rejection_reason"),
        col("processing_date")
    )
    
    # Write to CSV with header
    output_df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", "true") \
        .option("compression", "gzip") \
        .csv(output_dir)
    
    print(f"✓ Rejected orders written to: {output_dir}")


# ==============================================================================
# WRITE SUMMARY REPORT (Replaces COBOL 4000-GENERATE-SUMMARY-REPORT)
# ==============================================================================
def write_summary_report(orders_read_count: int, validated_df: DataFrame,
                        rejected_df: DataFrame, output_path: str,
                        processing_date: str, processing_time: str) -> None:
    """
    Generate and write summary report with aggregated metrics.
    
    COBOL Logic (paragraph 4000-GENERATE-SUMMARY-REPORT):
        Writes formatted report with:
        - Header with date and time
        - Total orders processed
        - Orders validated
        - Orders rejected
        - Total order value (sum of total_amount)
        - Total discounts (sum of discount_amount)
        - Total tax (sum of tax_amount)
        - Total profit (sum of profit_margin)
    
    Args:
        orders_read_count: Total number of orders read
        validated_df: DataFrame with validated orders
        rejected_df: DataFrame with rejected orders
        output_path: Base output directory path
        processing_date: Processing date (YYYYMMDD format)
        processing_time: Processing time (HHMMSS format)
    """
    # Count records
    orders_validated = validated_df.count()
    orders_rejected = rejected_df.count()
    
    # Aggregate financial metrics from validated orders
    if orders_validated > 0:
        metrics = validated_df.agg(
            spark_sum("total_amount").alias("total_order_value"),
            spark_sum("discount_amount").alias("total_discounts"),
            spark_sum("tax_amount").alias("total_tax"),
            spark_sum("profit_margin").alias("total_profit")
        ).collect()[0]
        
        total_order_value = float(metrics["total_order_value"] or 0)
        total_discounts = float(metrics["total_discounts"] or 0)
        total_tax = float(metrics["total_tax"] or 0)
        total_profit = float(metrics["total_profit"] or 0)
    else:
        total_order_value = 0.0
        total_discounts = 0.0
        total_tax = 0.0
        total_profit = 0.0
    
    # Format report (matching COBOL WS-REPORT-LINES layout)
    report_lines = []
    report_lines.append("=" * 80)
    report_lines.append(" " * 24 + "ORDER PROCESSING SUMMARY REPORT")
    report_lines.append("=" * 80)
    report_lines.append("")
    report_lines.append(f"DATE: {processing_date}     TIME: {processing_time}")
    report_lines.append("")
    report_lines.append("-" * 80)
    report_lines.append("")
    report_lines.append(f"TOTAL ORDERS PROCESSED:        {orders_read_count:>10,}")
    report_lines.append(f"ORDERS VALIDATED:              {orders_validated:>10,}")
    report_lines.append(f"ORDERS REJECTED:               {orders_rejected:>10,}")
    report_lines.append("")
    report_lines.append("-" * 80)
    report_lines.append("")
    report_lines.append(f"TOTAL ORDER VALUE:         ${total_order_value:>15,.2f}")
    report_lines.append(f"TOTAL DISCOUNTS:           ${total_discounts:>15,.2f}")
    report_lines.append(f"TOTAL TAX:                 ${total_tax:>15,.2f}")
    report_lines.append(f"TOTAL PROFIT:              ${total_profit:>15,.2f}")
    report_lines.append("")
    report_lines.append("=" * 80)
    
    # Write report to file
    output_file = os.path.join(output_path, "summary_report.txt")
    os.makedirs(output_path, exist_ok=True)
    
    with open(output_file, 'w') as f:
        f.write('\n'.join(report_lines))
    
    print(f"✓ Summary report written to: {output_file}")
    
    # Also print to console (matching COBOL DISPLAY statements)
    print("\n" + "\n".join(report_lines))


# ==============================================================================
# WRITE AUDIT LOG (Replaces COBOL 1100-WRITE-AUDIT-LOG)
# ==============================================================================
def write_audit_log(message: str, output_path: str, append: bool = True) -> None:
    """
    Write audit log entry.
    
    COBOL Logic (paragraph 1100-WRITE-AUDIT-LOG):
        MOVE SPACES TO AUDIT-LOG-RECORD
        STRING 'PROCESS STARTED AT: '
               WS-CURRENT-DATE
               ' '
               WS-CURRENT-TIME
               DELIMITED BY SIZE
               INTO AUDIT-LOG-RECORD
        WRITE AUDIT-LOG-RECORD.
    
    Args:
        message: Audit message to log
        output_path: Base output directory path
        append: Whether to append to existing log (default: True)
    """
    output_file = os.path.join(output_path, "audit_log.txt")
    os.makedirs(output_path, exist_ok=True)
    
    # Add timestamp to message
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    log_entry = f"[{timestamp}] {message}\n"
    
    # Write or append to audit log
    mode = 'a' if append else 'w'
    with open(output_file, mode) as f:
        f.write(log_entry)
    
    print(f"✓ Audit log entry: {message}")


# ==============================================================================
# WRITE DETAILED REJECTION REPORT (Additional utility)
# ==============================================================================
def write_rejection_analysis(rejected_df: DataFrame, output_path: str) -> None:
    """
    Write detailed rejection analysis report.
    
    This provides additional insights beyond COBOL, grouping rejections
    by rejection code for better visibility.
    
    Args:
        rejected_df: DataFrame with rejected orders
        output_path: Base output directory path
    """
    if rejected_df.count() == 0:
        print("✓ No rejected orders - skipping rejection analysis")
        return
    
    # Group by rejection code and count
    rejection_summary = rejected_df.groupBy("rejection_code", "rejection_reason") \
        .agg(count("*").alias("count")) \
        .orderBy("rejection_code")
    
    # Collect results
    rejection_data = rejection_summary.collect()
    
    # Format report
    report_lines = []
    report_lines.append("=" * 80)
    report_lines.append(" " * 26 + "REJECTION ANALYSIS REPORT")
    report_lines.append("=" * 80)
    report_lines.append("")
    report_lines.append(f"{'Code':<6} {'Count':<10} {'Reason'}")
    report_lines.append("-" * 80)
    
    for row in rejection_data:
        code = row["rejection_code"]
        reason = row["rejection_reason"]
        count_val = row["count"]
        report_lines.append(f"{code:<6} {count_val:<10} {reason}")
    
    report_lines.append("")
    report_lines.append("=" * 80)
    
    # Write to file
    output_file = os.path.join(output_path, "rejection_analysis.txt")
    
    with open(output_file, 'w') as f:
        f.write('\n'.join(report_lines))
    
    print(f"✓ Rejection analysis written to: {output_file}")


# ==============================================================================
# WRITE ALL OUTPUTS (Convenience function)
# ==============================================================================
def write_all_outputs(validated_df: DataFrame, rejected_df: DataFrame,
                     orders_read_count: int, output_path: str,
                     processing_date: str, processing_time: str,
                     output_format: str = "csv") -> None:
    """
    Write all output files in one call.
    
    This convenience function calls all individual write functions to generate
    complete output matching COBOL program behavior.
    
    Args:
        validated_df: DataFrame with validated orders
        rejected_df: DataFrame with rejected orders
        orders_read_count: Total orders read
        output_path: Base output directory path
        processing_date: Processing date (YYYYMMDD format)
        processing_time: Processing time (HHMMSS format)
        output_format: Format for validated orders - 'csv' or 'parquet'
    """
    # Create output directory
    os.makedirs(output_path, exist_ok=True)
    
    print("\n" + "=" * 80)
    print("Writing Output Files")
    print("=" * 80)
    
    # Write validated orders
    write_validated_orders(validated_df, output_path, output_format)
    
    # Write rejected orders
    write_rejected_orders(rejected_df, output_path)
    
    # Write summary report
    write_summary_report(orders_read_count, validated_df, rejected_df,
                        output_path, processing_date, processing_time)
    
    # Write rejection analysis (additional report)
    write_rejection_analysis(rejected_df, output_path)
    
    # Write completion audit log
    write_audit_log(
        f"OUTPUT GENERATION COMPLETED - Validated: {validated_df.count()}, "
        f"Rejected: {rejected_df.count()}",
        output_path,
        append=True
    )
    
    print("=" * 80)
    print("All output files written successfully")
    print("=" * 80 + "\n")


# ==============================================================================
# MODULE EXPORTS
# ==============================================================================
__all__ = [
    'write_validated_orders',
    'write_rejected_orders',
    'write_summary_report',
    'write_audit_log',
    'write_rejection_analysis',
    'write_all_outputs'
]
