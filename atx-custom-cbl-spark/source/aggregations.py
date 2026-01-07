"""
Aggregation and Summary Statistics Generation
COBOL: 4000-GENERATE-SUMMARY-REPORT, WS-ACCUMULATOR-FIELDS, WS-COUNTERS
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime
import logging


def generate_summary_statistics(orders_df: DataFrame, validated_orders_df: DataFrame, 
                                rejected_orders_df: DataFrame) -> dict:
    """
    Generate summary statistics matching COBOL accumulators and counters
    COBOL: WS-COUNTERS and WS-ACCUMULATOR-FIELDS
    
    Returns dictionary with all summary metrics
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("Generating summary statistics...")
    
    # Count statistics
    total_orders = orders_df.count()
    orders_validated = validated_orders_df.count()
    orders_rejected = rejected_orders_df.count()
    
    # Financial aggregations on validated orders
    financial_stats = validated_orders_df.agg(
        F.sum("total_amount").alias("total_order_value"),
        F.sum("discount_amount").alias("total_discount"),
        F.sum("tax_amount").alias("total_tax"),
        F.sum("profit_margin").alias("total_profit")
    ).collect()[0]
    
    # Rejection statistics by code
    rejection_counts = rejected_orders_df.groupBy("rejection_code").count().collect()
    rejection_dict = {row["rejection_code"]: row["count"] for row in rejection_counts}
    
    summary = {
        "report_date": int(datetime.now().strftime("%Y%m%d")),
        "report_time": int(datetime.now().strftime("%H%M%S")),
        "orders_read": total_orders,
        "orders_validated": orders_validated,
        "orders_rejected": orders_rejected,
        "customer_not_found": rejection_dict.get("CNF", 0),
        "product_not_found": rejection_dict.get("PNF", 0),
        "credit_limit_exceed": rejection_dict.get("CLE", 0),
        "invalid_quantity": rejection_dict.get("IQT", 0),
        "inactive_customer": rejection_dict.get("IAC", 0),
        "product_inactive": rejection_dict.get("PIA", 0),
        "insufficient_stock": rejection_dict.get("IST", 0),
        "total_order_value": float(financial_stats["total_order_value"] or 0),
        "total_discount": float(financial_stats["total_discount"] or 0),
        "total_tax": float(financial_stats["total_tax"] or 0),
        "total_profit": float(financial_stats["total_profit"] or 0)
    }
    
    logger.info(f"  Orders Read: {summary['orders_read']}")
    logger.info(f"  Orders Validated: {summary['orders_validated']}")
    logger.info(f"  Orders Rejected: {summary['orders_rejected']}")
    logger.info(f"  Total Order Value: ${summary['total_order_value']:,.2f}")
    logger.info(f"  Total Profit: ${summary['total_profit']:,.2f}")
    
    return summary
