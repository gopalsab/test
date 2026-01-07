"""
Fixed-Width File Parsers for COBOL Data Files
Handles parsing of COBOL flat files with PIC clause field positions
"""

from decimal import Decimal, ROUND_HALF_UP
from typing import List, Tuple, Dict, Any
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import *


def parse_fixed_width_line(line: str, field_specs: List[Tuple[str, int, int, str]]) -> Dict[str, Any]:
    """
    Parse a single fixed-width format line based on field specifications
    
    Args:
        line: Input line string
        field_specs: List of tuples (field_name, start_pos, length, data_type)
                     data_type can be: 'string', 'integer', 'long', 'decimal'
    
    Returns:
        Dictionary with parsed field values
    """
    result = {}
    
    for field_name, start_pos, length, data_type in field_specs:
        # Extract field value based on position and length
        end_pos = start_pos + length
        value_str = line[start_pos:end_pos].strip() if start_pos < len(line) else ""
        
        # Convert based on data type
        try:
            if not value_str or value_str == '':
                result[field_name] = None
            elif data_type == 'string':
                result[field_name] = value_str
            elif data_type == 'integer':
                result[field_name] = int(value_str) if value_str else 0
            elif data_type == 'long':
                result[field_name] = int(value_str) if value_str else 0
            elif data_type.startswith('decimal'):
                # Format: 'decimal(precision,scale)'
                # For COBOL PIC 9(n)V99, the decimal point is implied
                if value_str:
                    # Extract scale from data_type (e.g., 'decimal(9,2)' -> scale=2)
                    scale = int(data_type.split(',')[1].rstrip(')'))
                    # Convert to decimal with implied decimal point
                    # E.g., "00456789" with scale 2 becomes "4567.89"
                    numeric_value = int(value_str)
                    divisor = 10 ** scale
                    result[field_name] = Decimal(numeric_value) / Decimal(divisor)
                else:
                    result[field_name] = Decimal('0.00')
            else:
                result[field_name] = value_str
        except (ValueError, IndexError) as e:
            # Handle parsing errors gracefully
            result[field_name] = None
    
    return result


def read_fixed_width_file(spark: SparkSession, file_path: str, 
                          field_specs: List[Tuple[str, int, int, str]], 
                          schema: StructType) -> DataFrame:
    """
    Read fixed-width format file into DataFrame
    
    Args:
        spark: SparkSession instance
        file_path: Path to input file
        field_specs: Field specifications (name, start_pos, length, type)
        schema: PySpark schema for the resulting DataFrame
    
    Returns:
        DataFrame with parsed data
    """
    # Read file as text
    text_df = spark.read.text(file_path)
    
    # Create parsing UDF
    def parse_line(line):
        return parse_fixed_width_line(line, field_specs)
    
    # Parse each line (this is a simplified approach; production code should use RDD mapping)
    # For now, we'll use a different approach with substring operations
    
    parsed_df = text_df.select("value")
    
    # Add columns by extracting substrings based on field positions
    for field_name, start_pos, length, data_type in field_specs:
        if data_type == 'string':
            parsed_df = parsed_df.withColumn(
                field_name,
                F.trim(F.substring(F.col("value"), start_pos + 1, length))
            )
        elif data_type in ['integer', 'long']:
            parsed_df = parsed_df.withColumn(
                field_name,
                F.trim(F.substring(F.col("value"), start_pos + 1, length)).cast(LongType())
            )
        elif data_type.startswith('decimal'):
            # Extract scale from data_type
            scale = int(data_type.split(',')[1].rstrip(')'))
            precision = int(data_type.split('(')[1].split(',')[0])
            # Extract substring and convert to decimal with implied decimal point
            parsed_df = parsed_df.withColumn(
                field_name,
                (F.trim(F.substring(F.col("value"), start_pos + 1, length)).cast(LongType()) / 
                 F.lit(10 ** scale)).cast(DecimalType(precision, scale))
            )
    
    # Drop the original "value" column
    parsed_df = parsed_df.drop("value")
    
    return parsed_df


# ============================================================================
# CUSTOMER MASTER FILE PARSER
# ============================================================================

CUSTOMER_MASTER_FIELD_SPECS = [
    ("customer_id", 0, 10, "long"),
    ("customer_name", 10, 50, "string"),
    ("customer_type", 60, 2, "string"),
    ("credit_limit", 62, 11, "decimal(11,2)"),
    ("current_balance", 73, 11, "decimal(11,2)"),
    ("discount_tier", 84, 2, "integer"),
    ("status", 86, 1, "string"),
    ("region_code", 87, 3, "string"),
    ("last_order_date", 90, 8, "integer"),
    ("loyalty_points", 98, 7, "integer")
]


def parse_customer_master_file(spark: SparkSession, file_path: str, schema: StructType) -> DataFrame:
    """
    Parse CUSTOMER-MASTER-FILE (CUSTMAST.DAT)
    COBOL: PIC clauses mapped to field positions
    
    Args:
        spark: SparkSession
        file_path: Path to CUSTMAST.DAT
        schema: customer_master_schema from schemas.py
    
    Returns:
        DataFrame with customer master data
    """
    return read_fixed_width_file(spark, file_path, CUSTOMER_MASTER_FIELD_SPECS, schema)


# ============================================================================
# ORDER TRANSACTION FILE PARSER
# ============================================================================

ORDER_TRANSACTION_FIELD_SPECS = [
    ("order_id", 0, 12, "long"),
    ("customer_id", 12, 10, "long"),
    ("order_date", 22, 8, "integer"),
    ("order_time", 30, 6, "integer"),
    ("product_id", 36, 15, "string"),
    ("quantity", 51, 5, "integer"),
    ("unit_price", 56, 9, "decimal(9,2)"),
    ("discount_pct", 65, 4, "decimal(4,2)"),
    ("tax_rate", 69, 4, "decimal(4,2)"),
    ("shipping_method", 73, 2, "string"),
    ("priority_flag", 75, 1, "string"),
    ("sales_channel", 76, 3, "string"),
    ("promo_code", 79, 10, "string")
]


def parse_order_transaction_file(spark: SparkSession, file_path: str, schema: StructType) -> DataFrame:
    """
    Parse ORDER-TRANS-FILE (ORDTRANS.DAT)
    COBOL: Sequential file with fixed-width records
    
    Args:
        spark: SparkSession
        file_path: Path to ORDTRANS.DAT
        schema: order_transaction_schema from schemas.py
    
    Returns:
        DataFrame with order transaction data
    """
    return read_fixed_width_file(spark, file_path, ORDER_TRANSACTION_FIELD_SPECS, schema)


# ============================================================================
# PRODUCT CATALOG FILE PARSER
# ============================================================================

PRODUCT_CATALOG_FIELD_SPECS = [
    ("product_id", 0, 15, "string"),
    ("product_name", 15, 60, "string"),
    ("category_code", 75, 5, "string"),
    ("base_price", 80, 9, "decimal(9,2)"),
    ("cost_price", 89, 9, "decimal(9,2)"),
    ("stock_quantity", 98, 7, "integer"),
    ("reorder_level", 105, 5, "integer"),
    ("weight", 110, 7, "decimal(7,2)"),
    ("taxable_flag", 117, 1, "string"),
    ("status", 118, 1, "string")
]


def parse_product_catalog_file(spark: SparkSession, file_path: str, schema: StructType) -> DataFrame:
    """
    Parse PRODUCT-CATALOG-FILE (PRODCAT.DAT)
    COBOL: Indexed file with random access (read as sequential in Spark)
    
    Args:
        spark: SparkSession
        file_path: Path to PRODCAT.DAT
        schema: product_catalog_schema from schemas.py
    
    Returns:
        DataFrame with product catalog data
    """
    return read_fixed_width_file(spark, file_path, PRODUCT_CATALOG_FIELD_SPECS, schema)


# ============================================================================
# PRICING RULES FILE PARSER
# ============================================================================

PRICING_RULES_FIELD_SPECS = [
    ("rule_id", 0, 5, "integer"),
    ("customer_type", 5, 2, "string"),
    ("product_category", 7, 5, "string"),
    ("min_quantity", 12, 5, "integer"),
    ("max_quantity", 17, 5, "integer"),
    ("discount_pct", 22, 4, "decimal(4,2)"),
    ("effective_date", 26, 8, "integer"),
    ("expiry_date", 34, 8, "integer")
]


def parse_pricing_rules_file(spark: SparkSession, file_path: str, schema: StructType) -> DataFrame:
    """
    Parse PRICING-RULES-FILE (PRICERULE.DAT)
    COBOL: Sequential file - replaces WS-PRICING-RULE-TABLE OCCURS 100
    
    Args:
        spark: SparkSession
        file_path: Path to PRICERULE.DAT
        schema: pricing_rules_schema from schemas.py
    
    Returns:
        DataFrame with pricing rules data
    """
    return read_fixed_width_file(spark, file_path, PRICING_RULES_FIELD_SPECS, schema)


# ============================================================================
# UTILITY FUNCTIONS
# ============================================================================

def validate_dataframe(df: DataFrame, expected_schema: StructType, file_name: str) -> bool:
    """
    Validate DataFrame schema and check for empty data
    Replaces COBOL file status checks
    
    Args:
        df: DataFrame to validate
        expected_schema: Expected schema
        file_name: Name of file for error messages
    
    Returns:
        True if valid, raises exception otherwise
    """
    # Check if DataFrame is empty
    if df.rdd.isEmpty():
        raise ValueError(f"ERROR: {file_name} is empty - no records found")
    
    # Check schema compatibility (field names)
    df_fields = set(df.schema.fieldNames())
    expected_fields = set(expected_schema.fieldNames())
    
    missing_fields = expected_fields - df_fields
    if missing_fields:
        raise ValueError(f"ERROR: {file_name} missing required fields: {missing_fields}")
    
    return True


def log_dataframe_stats(df: DataFrame, file_name: str, logger) -> int:
    """
    Log DataFrame statistics - replaces COBOL record counting
    
    Args:
        df: DataFrame to profile
        file_name: Name of file for logging
        logger: Logger instance
    
    Returns:
        Record count
    """
    record_count = df.count()
    logger.info(f"  {file_name}: {record_count:,} records loaded")
    return record_count
