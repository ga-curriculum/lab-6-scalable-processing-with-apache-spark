# Lab 06: Building Scalable Pipelines with Apache Spark

**Duration:** 60 minutes  
**Format:** Hands-on Lab  
**Tools:** PySpark, AWS S3 (or local alternative)

---

## Overview

In this lab, you will build a complete data processing pipeline using Apache Spark. You'll apply the concepts from the lesson — lazy execution, transformations, actions, partitions, and the "filter early" pattern — to process sales transaction data and generate analytics-ready outputs.

This lab demonstrates the **production workflow**: uploading data to cloud storage, processing with Spark, and writing results back to the cloud. A local alternative is provided for environments without cloud access.

---

## Learning Objectives

By the end of this lab, you will be able to:

1. Upload datasets to cloud object storage (S3/GCS)
2. Initialize a SparkSession and load data from cloud storage
3. Apply transformations (filter, select, withColumn, groupBy)
4. Perform aggregations and joins efficiently
5. Write partitioned output to Parquet format in the cloud
6. Use explain() to understand execution plans
7. Apply the "filter early" optimization pattern

---

## Scenario

You are a data engineer at **RetailPulse**, an e-commerce analytics company. Your task is to process raw sales transaction data and create:

1. **Daily revenue summary** — aggregated sales by date
2. **Category performance report** — sales metrics by product category
3. **Regional customer analysis** — customer spending by region
4. **Enriched transactions** — transactions joined with customer and product details

These outputs will be consumed by:
- Business intelligence dashboards
- ML models for demand forecasting
- Finance team for reporting

---

## Part 0: Environment Setup and Data Upload

Before processing data with Spark, you need to upload your datasets to cloud storage. This section covers both **cloud setup (recommended)** and a **local alternative**.

---

### Option A: Cloud Setup (AWS S3) — Recommended

#### Step 1: Install AWS CLI and Configure Credentials

```bash
# Install AWS CLI (if not already installed)
pip install awscli

# Configure your credentials
aws configure
# Enter your AWS Access Key ID, Secret Access Key, and region (e.g., us-east-1)
```

#### Step 2: Create an S3 Bucket

```bash
# Create a bucket (bucket names must be globally unique)
aws s3 mb s3://retailpulse-data-lab-<your-initials>

# Example:
aws s3 mb s3://retailpulse-data-lab-jsmith
```

#### Step 3: Upload Datasets to S3

```bash
# Navigate to your datasets folder
cd datasets/

# Upload all CSV files to the raw layer
aws s3 cp sales_transactions.csv s3://retailpulse-data-lab-<your-initials>/raw/transactions/
aws s3 cp customers.csv s3://retailpulse-data-lab-<your-initials>/raw/customers/
aws s3 cp products.csv s3://retailpulse-data-lab-<your-initials>/raw/products/

# Verify uploads
aws s3 ls s3://retailpulse-data-lab-<your-initials>/raw/ --recursive
```

#### Step 4: Set Your Bucket Name for the Lab

```python
# In your notebook, set this variable to your bucket
BUCKET_NAME = "retailpulse-data-lab-<your-initials>"
S3_PATH = f"s3a://{BUCKET_NAME}"
```

#### Step 5: Install Hadoop-AWS Package for S3 Access

When creating your SparkSession, include the hadoop-aws package:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RetailPulse Analytics") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()
```

**Note:** If using AWS credentials from `~/.aws/credentials`, Spark will pick them up automatically. Otherwise, you can configure them explicitly (not recommended for production):

```python
spark._jsc.hadoopConfiguration().set("fs.s3a.access.key", "YOUR_ACCESS_KEY")
spark._jsc.hadoopConfiguration().set("fs.s3a.secret.key", "YOUR_SECRET_KEY")
```

---

### Option A: Cloud Setup (Google Cloud Storage) — Alternative

#### Step 1: Install and Configure gcloud CLI

```bash
# Install gcloud CLI (if not already installed)
# See: https://cloud.google.com/sdk/docs/install

# Authenticate
gcloud auth login
gcloud config set project YOUR_PROJECT_ID
```

#### Step 2: Create a GCS Bucket

```bash
# Create a bucket
gsutil mb gs://retailpulse-data-lab-<your-initials>
```

#### Step 3: Upload Datasets to GCS

```bash
# Upload all CSV files
gsutil cp sales_transactions.csv gs://retailpulse-data-lab-<your-initials>/raw/transactions/
gsutil cp customers.csv gs://retailpulse-data-lab-<your-initials>/raw/customers/
gsutil cp products.csv gs://retailpulse-data-lab-<your-initials>/raw/products/

# Verify uploads
gsutil ls gs://retailpulse-data-lab-<your-initials>/raw/
```

#### Step 4: Configure Spark for GCS

```python
spark = SparkSession.builder \
    .appName("RetailPulse Analytics") \
    .config("spark.jars.packages", "com.google.cloud.bigdataoss:gcs-connector:hadoop3-2.2.5") \
    .getOrCreate()

# Set GCS path
GCS_PATH = "gs://retailpulse-data-lab-<your-initials>"
```

---

### Option B: Local Setup (No Cloud Access)

If you don't have access to cloud storage, you can run the lab entirely locally.

#### Step 1: Verify Local Datasets

Ensure the datasets are in the `../datasets/` folder:

```
datasets/
├── sales_transactions.csv
├── customers.csv
└── products.csv
```

#### Step 2: Create Output Directory

```bash
mkdir -p output
```

#### Step 3: Set Local Paths

```python
# In your notebook, use local paths
DATA_PATH = "../datasets"
OUTPUT_PATH = "./output"
```

#### Step 4: Simple SparkSession (No Cloud Config)

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RetailPulse Analytics") \
    .master("local[*]") \
    .getOrCreate()
```

---

### Path Configuration Summary

Use these variables throughout the lab based on your setup:

```python
# === CHOOSE YOUR ENVIRONMENT ===

# Option A: AWS S3
BUCKET_NAME = "retailpulse-data-lab-<your-initials>"
DATA_PATH = f"s3a://{BUCKET_NAME}/raw"
OUTPUT_PATH = f"s3a://{BUCKET_NAME}/curated"

# Option A: Google Cloud Storage
# DATA_PATH = "gs://retailpulse-data-lab-<your-initials>/raw"
# OUTPUT_PATH = "gs://retailpulse-data-lab-<your-initials>/curated"

# Option B: Local
# DATA_PATH = "../datasets"
# OUTPUT_PATH = "./output"
```

---

## Datasets

You have three datasets (either in cloud storage or locally):

### sales_transactions.csv (10,000 rows)
| Column | Type | Description |
|--------|------|-------------|
| transaction_id | string | Unique transaction identifier |
| transaction_date | date | Date of transaction |
| customer_id | string | Customer identifier |
| product_name | string | Name of product purchased |
| category | string | Product category |
| region | string | Geographic region |
| quantity | integer | Quantity purchased |
| unit_price | decimal | Price per unit |
| total_amount | decimal | Total transaction value |

### customers.csv (500 rows)
| Column | Type | Description |
|--------|------|-------------|
| customer_id | string | Unique customer identifier |
| customer_name | string | Customer name |
| email | string | Customer email |
| region | string | Customer region |
| segment | string | Customer segment (Standard/Premium/Enterprise) |
| signup_date | date | Account creation date |

### products.csv (30 rows)
| Column | Type | Description |
|--------|------|-------------|
| product_id | string | Unique product identifier |
| product_name | string | Product name |
| category | string | Product category |
| base_price | decimal | Base price |
| cost | decimal | Product cost |
| supplier | string | Supplier name |

---

## Lab Tasks

### Part 1: Setup and Data Loading (10 minutes)

**Task 1.1:** Initialize SparkSession

Create a SparkSession with the app name "RetailPulse Analytics". Use the appropriate configuration based on your environment (cloud or local) from Part 0.

**Task 1.2:** Load the datasets

Load all three CSV files into Spark DataFrames:

```python
# Cloud (S3)
transactions_df = spark.read.csv(f"{DATA_PATH}/transactions/sales_transactions.csv", header=True, inferSchema=True)
customers_df = spark.read.csv(f"{DATA_PATH}/customers/customers.csv", header=True, inferSchema=True)
products_df = spark.read.csv(f"{DATA_PATH}/products/products.csv", header=True, inferSchema=True)

# Local alternative
# transactions_df = spark.read.csv(f"{DATA_PATH}/sales_transactions.csv", header=True, inferSchema=True)
# customers_df = spark.read.csv(f"{DATA_PATH}/customers.csv", header=True, inferSchema=True)
# products_df = spark.read.csv(f"{DATA_PATH}/products.csv", header=True, inferSchema=True)
```

**Task 1.3:** Explore the data

- Print the schema for each DataFrame
- Show the first 5 rows of each
- Count the total rows in each DataFrame

---

### Part 2: Basic Transformations (15 minutes)

**Task 2.1:** Filter high-value transactions

Create a DataFrame containing only transactions where `total_amount > 200`.

- Count how many high-value transactions exist
- Show the top 10 by total_amount

**Task 2.2:** Add computed columns

Create a new DataFrame with these additional columns:
- `year`: extracted from transaction_date
- `month`: extracted from transaction_date
- `profit_estimate`: total_amount * 0.3 (assuming 30% margin)

**Task 2.3:** Select and rename columns

Create a clean transactions DataFrame with only:
- `transaction_id`
- `transaction_date`
- `customer_id`
- `category`
- `total_amount` (renamed to `revenue`)

---

### Part 3: Aggregations (15 minutes)

**Task 3.1:** Daily revenue summary

Create an aggregated DataFrame with daily totals:
- Group by `transaction_date`
- Calculate: `transaction_count`, `total_revenue`, `avg_transaction_value`
- Order by date ascending

**Task 3.2:** Category performance

Create a category summary with:
- Group by `category`
- Calculate: `transaction_count`, `total_revenue`, `total_quantity`, `avg_unit_price`
- Order by `total_revenue` descending

**Task 3.3:** Regional analysis

Create a regional summary with:
- Group by `region`
- Calculate: `unique_customers` (approximate), `total_revenue`, `transaction_count`
- Order by `total_revenue` descending

---

### Part 4: Joins and Optimization (15 minutes)

**Task 4.1:** Enrich transactions with customer data

Join `transactions` with `customers` to add customer segment information.

**Important:** Apply the "filter early" pattern:
1. First, filter customers to only Premium and Enterprise segments
2. Then join with transactions
3. Compare the execution plan with/without early filtering using `explain()`

**Task 4.2:** Calculate customer lifetime value

Using the enriched data:
- Group by `customer_id`, `customer_name`, `segment`
- Calculate: `total_spent`, `transaction_count`, `avg_transaction`
- Filter to customers with at least 5 transactions
- Order by `total_spent` descending

---

### Part 5: Writing Output (5 minutes)

**Task 5.1:** Write daily revenue to Parquet

Write the daily revenue summary to Parquet format:
- Output path: `{OUTPUT_PATH}/daily_revenue/`
- Mode: overwrite

```python
# Cloud example
daily_revenue.write.mode("overwrite").parquet(f"{OUTPUT_PATH}/daily_revenue/")

# Local example
# daily_revenue.write.mode("overwrite").parquet("output/daily_revenue/")
```

**Task 5.2:** Write partitioned category data

Write transactions partitioned by year and month:
- Output path: `{OUTPUT_PATH}/transactions_partitioned/`
- Partition columns: `year`, `month`
- Mode: overwrite

```python
# Cloud example
transactions_enriched.write \
    .mode("overwrite") \
    .partitionBy("year", "month") \
    .parquet(f"{OUTPUT_PATH}/transactions_partitioned/")
```

**Task 5.3:** Verify the output

For cloud storage:
```bash
# AWS S3
aws s3 ls s3://retailpulse-data-lab-<your-initials>/curated/ --recursive

# GCS
gsutil ls gs://retailpulse-data-lab-<your-initials>/curated/
```

For local:
```python
import os
os.listdir("output/")
```

Read back the Parquet files and verify row counts.

---

## Stretch Goals (Optional)

If you finish early, try these additional challenges:

### Stretch 1: Window Functions

Calculate running totals:
- For each customer, calculate their cumulative spend over time
- Use a window function partitioned by customer_id, ordered by transaction_date

### Stretch 2: Broadcast Join

Since `products.csv` is small (30 rows), use a broadcast join:
- Broadcast the products DataFrame
- Join with transactions to add cost information
- Calculate actual profit per transaction

### Stretch 3: Execution Plan Analysis

Use `explain(True)` to analyze:
- A simple filter operation
- A groupBy aggregation
- A join operation

Identify which operations cause shuffles and which don't.

---

## Submission Checklist

Before completing the lab, verify:

- [ ] SparkSession initialized successfully
- [ ] All three datasets loaded correctly
- [ ] High-value transactions filtered (Task 2.1)
- [ ] Computed columns added (Task 2.2)
- [ ] Daily revenue summary created (Task 3.1)
- [ ] Category performance report created (Task 3.2)
- [ ] Customer enrichment join completed with early filtering (Task 4.1)
- [ ] Customer lifetime value calculated (Task 4.2)
- [ ] Parquet outputs written successfully (Task 5.1, 5.2)
- [ ] Output files verified

---

## Common Issues and Solutions

### Issue: SparkSession won't start
**Solution:** Ensure Java is installed and JAVA_HOME is set. In local mode, Spark uses the local JVM.

### Issue: Out of memory errors
**Solution:** In local mode with limited RAM, avoid `collect()` on large DataFrames. Use `show()` or `take()` instead.

### Issue: Slow performance
**Solution:** This is expected in local mode. Focus on correctness; performance improves with cluster resources.

### Issue: Schema inference issues
**Solution:** Use `inferSchema=True` when reading CSV, or define explicit schemas for production code.

---

## Key Concepts Applied

| Concept | Where Applied |
|---------|---------------|
| Lazy execution | All transformations (execution only on actions) |
| Filter early | Task 4.1 (filter before join) |
| Aggregations | Tasks 3.1, 3.2, 3.3 |
| Joins | Task 4.1, Stretch 2 |
| Partitioned writes | Task 5.2 |
| Execution plans | Task 4.1 (explain()) |
