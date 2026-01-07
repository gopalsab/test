"""
Output Writers for DataFrame Write Operations
COBOL: WRITE statements converted to df.write operations
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from datetime import datetime
import logging
import os


def write_validated_orders(df: DataFrame, output_path: str, output_format: str = "parquet"):
    """
    Write validated orders to output file
    COBOL: WRITE VALIDATED-ORDER-RECORD (3700-WRITE-VALIDATED-ORDER)
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info(f"Writing validated orders to: {output_path}")
    
    try:
        if output_format == "parquet":
            df.write.mode("overwrite").parquet(output_path, compression="snappy")
        else:  # CSV
            df.write.mode("overwrite").option("header", True).csv(output_path)
        
        logger.info(f"  Successfully wrote {df.count()} validated orders")
    except Exception as e:
        logger.error(f"  ERROR writing validated orders: {str(e)}")
        raise


def write_rejected_orders(df: DataFrame, output_path: str, output_format: str = "parquet"):
    """
    Write rejected orders to output file
    COBOL: WRITE REJECTED-ORDER-RECORD (3800-WRITE-REJECTED-ORDER)
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info(f"Writing rejected orders to: {output_path}")
    
    try:
        if output_format == "parquet":
            df.write.mode("overwrite").parquet(output_path, compression="snappy")
        else:
            df.write.mode("overwrite").option("header", True).csv(output_path)
        
        logger.info(f"  Successfully wrote {df.count()} rejected orders")
    except Exception as e:
        logger.error(f"  ERROR writing rejected orders: {str(e)}")
        raise


def write_summary_report(spark: SparkSession, summary_dict: dict, output_path: str):
    """
    Write summary report with formatted output
    COBOL: 4000-GENERATE-SUMMARY-REPORT writing to SUMMARY-REPORT-FILE
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info(f"Writing summary report to: {output_path}")
    
    try:
        # Create DataFrame from summary dictionary
        summary_df = spark.createDataFrame([summary_dict])
        summary_df.write.mode("overwrite").option("header", True).csv(output_path)
        
        logger.info(f"  Successfully wrote summary report")
    except Exception as e:
        logger.error(f"  ERROR writing summary report: {str(e)}")
        raise


def write_audit_log(spark: SparkSession, start_time: datetime, end_time: datetime, 
                    summary_dict: dict, output_path: str, status: str = "SUCCESS"):
    """
    Write audit log with process details
    COBOL: 1100-WRITE-AUDIT-LOG
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info(f"Writing audit log to: {output_path}")
    
    try:
        duration = (end_time - start_time).total_seconds()
        
        audit_record = {
            "log_timestamp": start_time.strftime("%Y-%m-%d %H:%M:%S"),
            "event_type": "ORDER_PROCESSING_ETL",
            "record_count": summary_dict["orders_read"],
            "status": status,
            "message": f"Processed {summary_dict['orders_read']} orders in {duration:.2f} seconds. "
                      f"Validated: {summary_dict['orders_validated']}, "
                      f"Rejected: {summary_dict['orders_rejected']}"
        }
        
        audit_df = spark.createDataFrame([audit_record])
        audit_df.write.mode("overwrite").option("header", True).csv(output_path)
        
        logger.info(f"  Successfully wrote audit log")
    except Exception as e:
        logger.error(f"  ERROR writing audit log: {str(e)}")
        raise
