"""
Validation Rules and Rejection Logic
Translates COBOL PROCEDURE DIVISION validation paragraphs to PySpark operations
Paragraphs: 3200-VALIDATE-CUSTOMER, 3300-VALIDATE-PRODUCT, 3400-VALIDATE-QUANTITY
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import *
from config import (
    CUSTOMER_STATUS_ACTIVE,
    PRODUCT_STATUS_ACTIVE,
    REJECTION_CODES
)
import logging


# ============================================================================
# REJECTION MESSAGES (from COBOL WS-REJECTION-MESSAGES)
# ============================================================================

REJECTION_MESSAGES = {
    "CNF": "Customer Not Found in Master File",
    "PNF": "Product Not Found in Catalog",
    "IAC": "Customer Account is Inactive or Suspended",
    "PIA": "Product is Discontinued or Inactive",
    "IST": "Insufficient Stock Available",
    "IQT": "Invalid Quantity - Must Be Greater Than Zero",
    "CLE": "Order Exceeds Customer Credit Limit"
}


# ============================================================================
# VALIDATION FUNCTIONS
# ============================================================================

def validate_customer(orders_df: DataFrame, customers_df: DataFrame) -> DataFrame:
    """
    Validate customer existence and status
    COBOL: 3200-VALIDATE-CUSTOMER paragraph
    
    Implements:
    - Customer lookup (COBOL: READ CUSTOMER-MASTER-FILE INVALID KEY)
    - Active status check (COBOL: IF NOT CM-ACTIVE)
    
    Args:
        orders_df: Order transactions DataFrame
        customers_df: Customer master DataFrame
    
    Returns:
        DataFrame with customer validation columns added
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("  Performing customer validation...")
    
    # Left join orders with customers on customer_id
    # This emulates COBOL indexed READ with INVALID KEY check
    validated_df = orders_df.join(
        customers_df,
        orders_df.customer_id == customers_df.customer_id,
        "left"
    )
    
    # Add validation columns using when().otherwise() chains
    # Equivalent to COBOL IF-THEN-ELSE logic
    
    # Check 1: Customer Not Found (INVALID KEY in COBOL)
    validated_df = validated_df.withColumn(
        "customer_validation_status",
        F.when(F.col(customers_df.customer_id).isNull(), "CNF")
        .when(F.col("status") != CUSTOMER_STATUS_ACTIVE, "IAC")  # Check 2: Inactive customer
        .otherwise("VALID")
    )
    
    # Add rejection reason
    validated_df = validated_df.withColumn(
        "customer_rejection_reason",
        F.when(F.col("customer_validation_status") == "CNF", F.lit(REJECTION_MESSAGES["CNF"]))
        .when(F.col("customer_validation_status") == "IAC", F.lit(REJECTION_MESSAGES["IAC"]))
        .otherwise(F.lit(None))
    )
    
    # Rename columns to avoid conflicts (customer fields prefixed with cm_)
    for field in customers_df.schema.fieldNames():
        if field != "customer_id":
            validated_df = validated_df.withColumnRenamed(field, f"cm_{field}")
    
    customer_not_found = validated_df.filter(F.col("customer_validation_status") == "CNF").count()
    inactive_customer = validated_df.filter(F.col("customer_validation_status") == "IAC").count()
    
    logger.info(f"    Customer Not Found: {customer_not_found}")
    logger.info(f"    Inactive Customers: {inactive_customer}")
    
    return validated_df


def validate_product(validated_df: DataFrame, products_df: DataFrame) -> DataFrame:
    """
    Validate product existence, status, and stock availability
    COBOL: 3300-VALIDATE-PRODUCT paragraph
    
    Implements:
    - Product lookup (COBOL: READ PRODUCT-CATALOG-FILE INVALID KEY)
    - Active status check (COBOL: IF NOT PC-ACTIVE)
    - Stock availability check (COBOL: IF OT-QUANTITY > PC-STOCK-QUANTITY)
    
    Args:
        validated_df: Orders with customer validation
        products_df: Product catalog DataFrame
    
    Returns:
        DataFrame with product validation columns added
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("  Performing product validation...")
    
    # Left join orders with products on product_id
    validated_df = validated_df.join(
        products_df,
        validated_df.product_id == products_df.product_id,
        "left"
    )
    
    # Add product validation status
    validated_df = validated_df.withColumn(
        "product_validation_status",
        F.when(F.col(products_df.product_id).isNull(), "PNF")  # Product not found
        .when(F.col("status") != PRODUCT_STATUS_ACTIVE, "PIA")  # Product inactive
        .when(F.col("quantity") > F.col("stock_quantity"), "IST")  # Insufficient stock
        .otherwise("VALID")
    )
    
    # Add rejection reason
    validated_df = validated_df.withColumn(
        "product_rejection_reason",
        F.when(F.col("product_validation_status") == "PNF", F.lit(REJECTION_MESSAGES["PNF"]))
        .when(F.col("product_validation_status") == "PIA", F.lit(REJECTION_MESSAGES["PIA"]))
        .when(F.col("product_validation_status") == "IST", F.lit(REJECTION_MESSAGES["IST"]))
        .otherwise(F.lit(None))
    )
    
    # Rename product columns to avoid conflicts (prefix with pc_)
    for field in products_df.schema.fieldNames():
        if field != "product_id":
            validated_df = validated_df.withColumnRenamed(field, f"pc_{field}")
    
    product_not_found = validated_df.filter(F.col("product_validation_status") == "PNF").count()
    product_inactive = validated_df.filter(F.col("product_validation_status") == "PIA").count()
    insufficient_stock = validated_df.filter(F.col("product_validation_status") == "IST").count()
    
    logger.info(f"    Product Not Found: {product_not_found}")
    logger.info(f"    Product Inactive: {product_inactive}")
    logger.info(f"    Insufficient Stock: {insufficient_stock}")
    
    return validated_df


def validate_quantity(validated_df: DataFrame) -> DataFrame:
    """
    Validate order quantity
    COBOL: 3400-VALIDATE-QUANTITY paragraph
    
    Implements:
    - Quantity check (COBOL: IF OT-QUANTITY <= ZERO)
    
    Args:
        validated_df: Orders with customer and product validation
    
    Returns:
        DataFrame with quantity validation column added
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("  Performing quantity validation...")
    
    # Add quantity validation status
    validated_df = validated_df.withColumn(
        "quantity_validation_status",
        F.when((F.col("quantity").isNull()) | (F.col("quantity") <= 0), "IQT")
        .otherwise("VALID")
    )
    
    # Add rejection reason
    validated_df = validated_df.withColumn(
        "quantity_rejection_reason",
        F.when(F.col("quantity_validation_status") == "IQT", F.lit(REJECTION_MESSAGES["IQT"]))
        .otherwise(F.lit(None))
    )
    
    invalid_quantity = validated_df.filter(F.col("quantity_validation_status") == "IQT").count()
    logger.info(f"    Invalid Quantity: {invalid_quantity}")
    
    return validated_df


def consolidate_validation_status(validated_df: DataFrame) -> DataFrame:
    """
    Consolidate all validation results into single status and rejection fields
    Implements COBOL early rejection logic with WS-EOF-ORDER-FLAG
    
    Args:
        validated_df: DataFrame with all validation columns
    
    Returns:
        DataFrame with consolidated is_valid, rejection_code, rejection_reason columns
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("  Consolidating validation results...")
    
    # Determine overall validation status
    # Order of precedence: customer → product → quantity
    validated_df = validated_df.withColumn(
        "is_valid",
        (F.col("customer_validation_status") == "VALID") &
        (F.col("product_validation_status") == "VALID") &
        (F.col("quantity_validation_status") == "VALID")
    )
    
    # Set rejection code (first failure wins, matching COBOL early exit logic)
    validated_df = validated_df.withColumn(
        "rejection_code",
        F.when(F.col("customer_validation_status") != "VALID", F.col("customer_validation_status"))
        .when(F.col("product_validation_status") != "VALID", F.col("product_validation_status"))
        .when(F.col("quantity_validation_status") != "VALID", F.col("quantity_validation_status"))
        .otherwise(F.lit(None))
    )
    
    # Set rejection reason
    validated_df = validated_df.withColumn(
        "rejection_reason",
        F.when(F.col("customer_rejection_reason").isNotNull(), F.col("customer_rejection_reason"))
        .when(F.col("product_rejection_reason").isNotNull(), F.col("product_rejection_reason"))
        .when(F.col("quantity_rejection_reason").isNotNull(), F.col("quantity_rejection_reason"))
        .otherwise(F.lit(None))
    )
    
    # Log validation summary
    total_orders = validated_df.count()
    valid_orders = validated_df.filter(F.col("is_valid") == True).count()
    rejected_orders = validated_df.filter(F.col("is_valid") == False).count()
    
    logger.info(f"  Validation Summary:")
    logger.info(f"    Total Orders: {total_orders}")
    logger.info(f"    Valid Orders: {valid_orders}")
    logger.info(f"    Rejected Orders: {rejected_orders}")
    
    return validated_df


def perform_validation_pipeline(orders_df: DataFrame, customers_df: DataFrame, 
                                products_df: DataFrame) -> DataFrame:
    """
    Execute complete validation pipeline
    Orchestrates all validation steps in sequence
    
    Args:
        orders_df: Order transactions DataFrame
        customers_df: Customer master DataFrame
        products_df: Product catalog DataFrame
    
    Returns:
        Fully validated DataFrame with is_valid, rejection_code, rejection_reason columns
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("Starting validation pipeline...")
    
    # Step 1: Validate customer (3200-VALIDATE-CUSTOMER)
    validated_df = validate_customer(orders_df, customers_df)
    
    # Step 2: Validate product (3300-VALIDATE-PRODUCT)
    validated_df = validate_product(validated_df, products_df)
    
    # Step 3: Validate quantity (3400-VALIDATE-QUANTITY)
    validated_df = validate_quantity(validated_df)
    
    # Step 4: Consolidate validation results
    validated_df = consolidate_validation_status(validated_df)
    
    logger.info("Validation pipeline completed")
    
    return validated_df


def get_rejection_statistics(validated_df: DataFrame) -> dict:
    """
    Calculate rejection statistics by code
    Equivalent to COBOL counters: WS-CUSTOMER-NOT-FOUND, WS-PRODUCT-NOT-FOUND, etc.
    
    Args:
        validated_df: Validated DataFrame
    
    Returns:
        Dictionary with rejection counts by code
    """
    logger = logging.getLogger('order_processing_etl')
    
    # Group by rejection_code and count
    rejection_stats = validated_df.filter(F.col("is_valid") == False) \
        .groupBy("rejection_code") \
        .count() \
        .collect()
    
    # Convert to dictionary
    stats_dict = {row["rejection_code"]: row["count"] for row in rejection_stats}
    
    # Ensure all rejection codes are present (even with 0 count)
    for code in ["CNF", "PNF", "IAC", "PIA", "IST", "IQT"]:
        if code not in stats_dict:
            stats_dict[code] = 0
    
    logger.info("Rejection Statistics:")
    for code, count in stats_dict.items():
        logger.info(f"  {code} ({REJECTION_MESSAGES.get(code, 'Unknown')}): {count}")
    
    return stats_dict
