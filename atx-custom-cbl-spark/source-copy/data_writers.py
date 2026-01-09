"""
PySpark Data Writer Module - SIMPLIFIED FOR DEMO
=================================================
Implements write operations to replace COBOL WRITE statements.

COBOL Output Files:
- VALIDORD.OUT → validated_orders.csv
- REJECTORD.OUT → rejected_orders.csv
- SUMMARY.RPT → summary_report.txt
- AUDIT.LOG → audit_log.txt

Author: Migration Team
Date: 2026-01-09
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, sum as spark_sum
from datetime import datetime
import os


def write_validated_orders(validated_df, output_path, format="csv"):
    """Write validated orders to CSV (COBOL: 3700-WRITE-VALIDATED-ORDER)."""
    output_dir = os.path.join(output_path, "validated_orders")
    output_df = validated_df.select(
        col("order_id"), col("customer_id"), col("customer_name"),
        col("product_id"), col("product_name"), col("quantity"),
        col("unit_price"), col("subtotal"), col("discount_amount"),
        col("tax_amount"), col("total_amount"), col("profit_margin"),
        col("processing_date")
    )
    output_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_dir)
    print(f"✓ Validated orders written to: {output_dir}")


def write_rejected_orders(rejected_df, output_path):
    """Write rejected orders to CSV (COBOL: 3800-WRITE-REJECTED-ORDER)."""
    output_dir = os.path.join(output_path, "rejected_orders")
    output_df = rejected_df.select(
        col("order_id"), col("customer_id"),
        col("rejection_code"), col("rejection_reason"),
        col("processing_date")
    )
    output_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_dir)
    print(f"✓ Rejected orders written to: {output_dir}")


def write_summary_report(orders_read_count, validated_df, rejected_df,
                        output_path, processing_date, processing_time):
    """Generate summary report (COBOL: 4000-GENERATE-SUMMARY-REPORT)."""
    orders_validated = validated_df.count()
    orders_rejected = rejected_df.count()
    
    # Aggregate financial metrics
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
        total_order_value = total_discounts = total_tax = total_profit = 0.0
    
    # Format report
    report = []
    report.append("=" * 80)
    report.append(" " * 24 + "ORDER PROCESSING SUMMARY REPORT")
    report.append("=" * 80)
    report.append("")
    report.append(f"DATE: {processing_date}     TIME: {processing_time}")
    report.append("-" * 80)
    report.append(f"TOTAL ORDERS PROCESSED:        {orders_read_count:>10,}")
    report.append(f"ORDERS VALIDATED:              {orders_validated:>10,}")
    report.append(f"ORDERS REJECTED:               {orders_rejected:>10,}")
    report.append(f"TOTAL ORDER VALUE:         ${total_order_value:>15,.2f}")
    report.append(f"TOTAL DISCOUNTS:           ${total_discounts:>15,.2f}")
    report.append(f"TOTAL TAX:                 ${total_tax:>15,.2f}")
    report.append(f"TOTAL PROFIT:              ${total_profit:>15,.2f}")
    report.append("=" * 80)
    
    # Write report
    os.makedirs(output_path, exist_ok=True)
    with open(os.path.join(output_path, "summary_report.txt"), 'w') as f:
        f.write('\n'.join(report))
    
    print(f"✓ Summary report written")
    print("\n" + "\n".join(report))


def write_audit_log(message, output_path, append=True):
    """Write audit log entry (COBOL: 1100-WRITE-AUDIT-LOG)."""
    os.makedirs(output_path, exist_ok=True)
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    log_entry = f"[{timestamp}] {message}\n"
    mode = 'a' if append else 'w'
    with open(os.path.join(output_path, "audit_log.txt"), mode) as f:
        f.write(log_entry)
    print(f"✓ Audit log: {message}")


def write_all_outputs(validated_df, rejected_df, orders_read_count,
                     output_path, processing_date, processing_time, output_format="csv"):
    """Write all output files in one call."""
    os.makedirs(output_path, exist_ok=True)
    
    print("\n" + "=" * 80)
    print("Writing Output Files")
    print("=" * 80)
    
    write_validated_orders(validated_df, output_path, output_format)
    write_rejected_orders(rejected_df, output_path)
    write_summary_report(orders_read_count, validated_df, rejected_df,
                        output_path, processing_date, processing_time)
    
    write_audit_log(
        f"OUTPUT COMPLETED - Validated: {validated_df.count()}, Rejected: {rejected_df.count()}",
        output_path, append=True
    )
    
    print("=" * 80)
    print("All output files written successfully")
    print("=" * 80 + "\n")
