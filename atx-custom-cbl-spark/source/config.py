"""
EMR Configuration Parameters for COBOL to PySpark Migration
A06ET01 - Customer Order Processing System
"""

# ============================================================================
# SPARK CONFIGURATION SETTINGS
# ============================================================================

# Adaptive Query Execution Settings
SPARK_CONFIG = {
    # Enable Adaptive Query Execution for dynamic optimization
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    
    # Dynamic Partition Pruning
    "spark.sql.optimizer.dynamicPartitionPruning.enabled": "true",
    
    # Shuffle Partitions (adjust based on data volume)
    "spark.sql.shuffle.partitions": "200",
    
    # Broadcast Join Threshold (10MB default, can be increased for small dimension tables)
    "spark.sql.autoBroadcastJoinThreshold": "10485760",  # 10MB
    
    # Memory Management
    "spark.memory.fraction": "0.8",
    "spark.memory.storageFraction": "0.3",
    
    # Serialization
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    
    # SQL Settings
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    "spark.sql.files.maxPartitionBytes": "134217728",  # 128MB
    
    # Compression
    "spark.sql.parquet.compression.codec": "snappy",
    "spark.sql.inMemoryColumnarStorage.compressed": "true",
}

# ============================================================================
# EMR CLUSTER CONFIGURATION
# ============================================================================

EMR_CONFIG = {
    # Executor Configuration
    "executor_memory": "4g",
    "executor_cores": "2",
    "num_executors": "4",
    
    # Driver Configuration
    "driver_memory": "2g",
    "driver_cores": "1",
    
    # Deploy Mode
    "deploy_mode": "cluster",  # or "client" for interactive mode
    
    # Application Configuration
    "app_name": "COBOL_A06ET01_Order_Processing_ETL",
}

# ============================================================================
# FILE PATH CONFIGURATIONS
# ============================================================================

# Default input file paths (can be overridden by command-line arguments)
DEFAULT_INPUT_PATHS = {
    "customer_master": "s3://your-bucket/input/CUSTMAST.DAT",
    "order_transactions": "s3://your-bucket/input/ORDTRANS.DAT",
    "product_catalog": "s3://your-bucket/input/PRODCAT.DAT",
    "pricing_rules": "s3://your-bucket/input/PRICERULE.DAT",
}

# Default output file paths (can be overridden by command-line arguments)
DEFAULT_OUTPUT_PATHS = {
    "validated_orders": "s3://your-bucket/output/validated_orders",
    "rejected_orders": "s3://your-bucket/output/rejected_orders",
    "summary_report": "s3://your-bucket/output/summary_report",
    "audit_log": "s3://your-bucket/output/audit_log",
}

# Local paths for testing (non-EMR environment)
LOCAL_INPUT_PATHS = {
    "customer_master": "./CUSTMAST.DAT",
    "order_transactions": "./ORDTRANS.DAT",
    "product_catalog": "./PRODCAT.DAT",
    "pricing_rules": "./PRICERULE.DAT",
}

LOCAL_OUTPUT_PATHS = {
    "validated_orders": "./output/validated_orders",
    "rejected_orders": "./output/rejected_orders",
    "summary_report": "./output/summary_report",
    "audit_log": "./output/audit_log",
}

# ============================================================================
# LOGGING CONFIGURATION
# ============================================================================

LOGGING_CONFIG = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {
        "standard": {
            "format": "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            "datefmt": "%Y-%m-%d %H:%M:%S"
        },
        "detailed": {
            "format": "%(asctime)s - %(name)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s",
            "datefmt": "%Y-%m-%d %H:%M:%S"
        }
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "level": "INFO",
            "formatter": "standard",
            "stream": "ext://sys.stdout"
        }
    },
    "loggers": {
        "order_processing_etl": {
            "level": "INFO",
            "handlers": ["console"],
            "propagate": False
        }
    },
    "root": {
        "level": "INFO",
        "handlers": ["console"]
    }
}

# ============================================================================
# PROCESSING PARAMETERS
# ============================================================================

PROCESSING_CONFIG = {
    # Data validation thresholds
    "max_rejection_rate": 0.20,  # Warn if >20% of orders are rejected
    
    # Caching strategy
    "cache_customer_data": True,
    "cache_product_data": True,
    "cache_pricing_rules": True,
    
    # Output format
    "output_format": "parquet",  # or "csv"
    "csv_delimiter": "|",
    "csv_header": True,
    
    # Partitioning strategy
    "partition_validated_orders_by": "processing_date",
    "partition_rejected_orders_by": None,
    
    # Performance tuning
    "coalesce_output_files": True,
    "num_output_files": 1,
}

# ============================================================================
# BUSINESS CONSTANTS (from COBOL program)
# ============================================================================

# Customer Status Values
CUSTOMER_STATUS_ACTIVE = "A"
CUSTOMER_STATUS_SUSPENDED = "S"
CUSTOMER_STATUS_CLOSED = "C"

# Product Status Values
PRODUCT_STATUS_ACTIVE = "A"
PRODUCT_STATUS_DISCONTINUED = "D"

# Customer Types
CUSTOMER_TYPE_RETAIL = "RT"
CUSTOMER_TYPE_WHOLESALE = "WS"
CUSTOMER_TYPE_ENTERPRISE = "EN"

# Rejection Codes
REJECTION_CODES = {
    "CNF": "Customer Not Found",
    "PNF": "Product Not Found",
    "IAC": "Inactive Customer",
    "PIA": "Product Inactive",
    "IST": "Insufficient Stock",
    "IQT": "Invalid Quantity",
    "CLE": "Credit Limit Exceeded"
}
