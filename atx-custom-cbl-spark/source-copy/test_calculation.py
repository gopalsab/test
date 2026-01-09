#!/usr/bin/env python3
"""Test mathematical calculations."""
from pyspark.sql import SparkSession
from data_readers import read_all_input_files
from business_logic import process_orders
from datetime import datetime

spark = SparkSession.builder.appName('test').master('local[*]').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')

# Read test data
data = read_all_input_files(spark, '.')

# Test one order through complete pipeline
orders = data['orders'].limit(1)
customers = data['customers']
products = data['products']
pricing_rules = data['pricing_rules']

print("=== Input Order ===")
orders.select('order_id', 'customer_id', 'product_id', 'quantity', 'discount_pct', 'tax_rate').show(truncate=False)

print("\n=== Processing ===")
validated, rejected = process_orders(orders, customers, products, pricing_rules, 20260108)

if validated.count() > 0:
    print("\n=== Validated Order Calculations ===")
    validated.select('order_id', 'quantity', 'unit_price', 'subtotal', 'discount_amount', 'tax_amount', 'total_amount', 'profit_margin').show(truncate=False)
else:
    print("\n=== Rejected Order ===")
    rejected.show(truncate=False)

spark.stop()
