#!/usr/bin/env python3
"""
Sample Data Generator for Customer Analytics ETL
Creates sample Parquet files in S3 for testing
"""

import sys
import argparse
import random
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType,
    DecimalType, DateType
)
from pyspark.sql.functions import col, lit

def create_spark_session():
    """Create Spark session"""
    return SparkSession.builder \
        .appName('Sample_Data_Generator') \
        .config('spark.sql.parquet.compression.codec', 'snappy') \
        .getOrCreate()

def generate_customers(spark, num_records, batch_id):
    """Generate sample customer data"""
    print(f'Generating {num_records} customer records...')
    
    first_names = ['John', 'Jane', 'Michael', 'Emily', 'David', 'Sarah', 'James', 'Emma', 'Robert', 'Lisa']
    last_names = ['Smith', 'Johnson', 'Williams', 'Brown', 'Jones', 'Garcia', 'Miller', 'Davis', 'Rodriguez', 'Martinez']
    cities = ['New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix', 'Philadelphia', 'San Antonio', 'San Diego']
    states = ['NY', 'CA', 'IL', 'TX', 'AZ', 'PA', 'FL', 'OH']
    statuses = ['ACTIVE', 'ACTIVE', 'ACTIVE', 'INACTIVE']
    payment_history_opts = ['EXCELLENT', 'GOOD', 'FAIR', 'POOR']
    
    data = []
    today = datetime.now().date()
    
    for i in range(1, num_records + 1):
        first = random.choice(first_names)
        last = random.choice(last_names)
        birth_date = today - timedelta(days=random.randint(18*365, 70*365))
        reg_date = today - timedelta(days=random.randint(1, 1000))
        
        data.append((
            i,  # customer_id
            first,
            last,
            f'{first.lower()}.{last.lower()}@example.com',
            f'555-{random.randint(100, 999)}-{random.randint(1000, 9999)}',
            birth_date,
            f'{random.randint(100, 9999)} Main St',
            'Apt {random.randint(1, 500)}' if random.random() > 0.5 else None,
            random.choice(cities),
            random.choice(states),
            f'{random.randint(10000, 99999)}',
            'USA',
            reg_date,
            random.choice(statuses),
            random.choice(payment_history_opts),
            batch_id,
            today,
            today
        ))
    
    schema = StructType([
        StructField('customer_id', LongType(), False),
        StructField('first_name', StringType(), True),
        StructField('last_name', StringType(), True),
        StructField('email', StringType(), True),
        StructField('phone', StringType(), True),
        StructField('birth_date', DateType(), True),
        StructField('address_line1', StringType(), True),
        StructField('address_line2', StringType(), True),
        StructField('city', StringType(), True),
        StructField('state', StringType(), True),
        StructField('zip_code', StringType(), True),
        StructField('country', StringType(), True),
        StructField('registration_date', DateType(), True),
        StructField('status', StringType(), True),
        StructField('payment_history', StringType(), True),
        StructField('batch_id', LongType(), True),
        StructField('created_date', DateType(), True),
        StructField('updated_date', DateType(), True)
    ])
    
    return spark.createDataFrame(data, schema)

def generate_orders(spark, num_customers, num_orders, batch_id):
    """Generate sample order data"""
    print(f'Generating {num_orders} order records...')
    
    statuses = ['COMPLETED', 'COMPLETED', 'COMPLETED', 'PENDING', 'CANCELLED']
    payment_methods = ['CREDIT_CARD', 'DEBIT_CARD', 'PAYPAL', 'BANK_TRANSFER']
    return_flags = ['N', 'N', 'N', 'N', 'Y']
    
    data = []
    today = datetime.now().date()
    
    for i in range(1, num_orders + 1):
        order_date = today - timedelta(days=random.randint(1, 365))
        
        data.append((
            i,  # order_id
            random.randint(1, num_customers),  # customer_id
            order_date,
            round(random.uniform(10.0, 1000.0), 2),  # order_amount
            random.choice(statuses),
            random.choice(payment_methods),
            f'123 Ship St, City, ST {random.randint(10000, 99999)}',
            random.choice(return_flags),
            batch_id,
            today,
            today
        ))
    
    schema = StructType([
        StructField('order_id', LongType(), False),
        StructField('customer_id', LongType(), False),
        StructField('order_date', DateType(), False),
        StructField('order_amount', DecimalType(15, 2), True),
        StructField('status', StringType(), True),
        StructField('payment_method', StringType(), True),
        StructField('shipping_address', StringType(), True),
        StructField('return_flag', StringType(), True),
        StructField('batch_id', LongType(), True),
        StructField('created_date', DateType(), True),
        StructField('updated_date', DateType(), True)
    ])
    
    return spark.createDataFrame(data, schema)

def main():
    parser = argparse.ArgumentParser(description='Generate sample data for Customer Analytics ETL')
    parser.add_argument('--num-customers', type=int, default=1000, help='Number of customers')
    parser.add_argument('--num-orders', type=int, default=5000, help='Number of orders')
    parser.add_argument('--batch-id', type=int, default=int(datetime.now().strftime('%Y%m%d%H%M%S')))
    parser.add_argument('--output-path', type=str, required=True, help='S3 output path')
    args = parser.parse_args()
    
    print('='*60)
    print('Sample Data Generation Started')
    print('='*60)
    print(f'Customers: {args.num_customers}')
    print(f'Orders: {args.num_orders}')
    print(f'Batch ID: {args.batch_id}')
    print(f'Output Path: {args.output_path}')
    
    spark = create_spark_session()
    
    # Generate and write customers
    customers_df = generate_customers(spark, args.num_customers, args.batch_id)
    customers_path = f'{args.output_path}/customers/'
    print(f'Writing customers to: {customers_path}')
    customers_df.coalesce(5).write.mode('overwrite').parquet(customers_path)
    print(f'Customers written: {customers_df.count()}')
    
    # Generate and write orders
    orders_df = generate_orders(spark, args.num_customers, args.num_orders, args.batch_id)
    orders_path = f'{args.output_path}/orders/'
    print(f'Writing orders to: {orders_path}')
    orders_df.coalesce(5).write.mode('overwrite').parquet(orders_path)
    print(f'Orders written: {orders_df.count()}')
    
    print('='*60)
    print('Sample Data Generation Completed')
    print('='*60)
    
    spark.stop()
    return 0

if __name__ == '__main__':
    sys.exit(main())
