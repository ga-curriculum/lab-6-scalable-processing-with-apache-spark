# Lab 06 Instructor Guide: Building Scalable Pipelines with Apache Spark

**Duration:** 60 minutes  
**Format:** Hands-on Lab

---

## Lab Overview

This lab has students build a complete Spark pipeline processing sales data. The lab demonstrates the **production workflow**: uploading data to cloud storage, processing with Spark, and writing results back to the cloud. A local alternative is provided for environments without cloud access.

---

## Pre-Lab Checklist

### For Cloud Setup (Recommended)

- [ ] AWS CLI or gcloud CLI installed and configured
- [ ] Students have access to create S3 buckets or GCS buckets
- [ ] AWS credentials configured (`~/.aws/credentials` or environment variables)
- [ ] Python 3.8+ with PySpark 3.4+ installed
- [ ] Java 8 or 11 installed

### For Local Setup (Alternative)

- [ ] Python 3.8+ installed
- [ ] PySpark 3.4+ installed (`pip install pyspark`)
- [ ] Java 8 or 11 installed (required by Spark)
- [ ] Datasets copied to `../datasets/` directory
- [ ] Jupyter or IDE ready for notebook execution

### Quick Environment Test

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Test").getOrCreate()
print(f"Spark version: {spark.version}")
spark.stop()
```

If this runs without errors, the environment is ready.

---

## Part 0: Data Upload to Cloud (10-15 minutes)

**This is a critical step for the cloud workflow.** Walk students through:

### AWS S3

```bash
# Create bucket
aws s3 mb s3://retailpulse-data-lab-<initials>

# Upload datasets
aws s3 cp sales_transactions.csv s3://retailpulse-data-lab-<initials>/raw/transactions/
aws s3 cp customers.csv s3://retailpulse-data-lab-<initials>/raw/customers/
aws s3 cp products.csv s3://retailpulse-data-lab-<initials>/raw/products/

# Verify
aws s3 ls s3://retailpulse-data-lab-<initials>/raw/ --recursive
```

### Common Issues with Cloud Setup

| Issue | Solution |
|-------|----------|
| "Access Denied" on S3 | Check IAM permissions, ensure bucket policy allows access |
| Spark can't find hadoop-aws | Verify `spark.jars.packages` config is set correctly |
| Credentials not found | Run `aws configure` or set environment variables |
| Bucket name already exists | S3 bucket names are globally unique; add random suffix |

### For Students Without Cloud Access

Direct them to **Option B: Local Setup** in the notebook. All Spark operations work identically with local files.

---

## Time Allocation

| Part | Duration | Focus |
|------|----------|-------|
| Part 1: Setup and Loading | 10 min | SparkSession, CSV loading |
| Part 2: Basic Transformations | 15 min | filter, select, withColumn |
| Part 3: Aggregations | 15 min | groupBy, agg, orderBy |
| Part 4: Joins and Optimization | 15 min | join, filter early, explain |
| Part 5: Writing Output | 5 min | Parquet, partitioning |

---

## Part-by-Part Guidance

### Part 1: Setup and Data Loading (10 min)

**Common Issues:**
- Java not found → Ensure JAVA_HOME is set
- SparkSession hangs → May need to increase driver memory for larger datasets

**Key Points to Emphasize:**
- Local mode uses `local[*]` to use all cores
- Schema inference is convenient but explicit schemas are better for production
- `printSchema()` is essential for understanding data structure

**Expected Output Verification:**
- transactions: 10,000 rows
- customers: 500 rows
- products: 30 rows

---

### Part 2: Basic Transformations (15 min)

**Key Points to Emphasize:**
- `filter()` does NOT execute immediately (lazy)
- `count()` triggers execution (action)
- `withColumn()` creates new DataFrame, doesn't modify in place

**Common Mistakes:**
- Using Python datetime instead of Spark functions
- Forgetting that Spark DataFrames are immutable

**Guidance for Task 2.2:**
```python
from pyspark.sql.functions import year, month, col

# Correct way to extract date parts
df.withColumn("year", year(col("transaction_date")))
```

---

### Part 3: Aggregations (15 min)

**Key Points to Emphasize:**
- GroupBy causes shuffle (expensive)
- Multiple aggregations in single `agg()` is more efficient than chaining
- `approx_count_distinct()` is faster than `countDistinct()` for large data

**Common Mistakes:**
- Forgetting to import aggregation functions
- Using `count()` instead of `count("*")` inside agg

**Expected Results (approximate):**
- Daily revenue: ~730 rows (2 years of data)
- Category performance: 5 rows (5 categories)
- Regional analysis: 4 rows (4 regions)

---

### Part 4: Joins and Optimization (15 min)

**This is the most important part for learning.**

**Key Teaching Moment: Filter Early Pattern**

Show students two approaches:

```python
# BAD: Filter after join (processes more data)
result_bad = transactions.join(customers, "customer_id") \
    .filter(col("segment").isin(["Premium", "Enterprise"]))

# GOOD: Filter before join (less data to shuffle)
customers_filtered = customers.filter(col("segment").isin(["Premium", "Enterprise"]))
result_good = transactions.join(customers_filtered, "customer_id")
```

Have students run `explain()` on both to see the difference.

**Discussion Prompts:**
- "Why does filtering before the join improve performance?"
- "What would happen if the customers table had 10 million rows?"

**Expected Results for Task 4.2:**
- Customers with 5+ transactions: varies, but should be ~100-200 customers

---

### Part 5: Writing Output (5 min)

**Key Points to Emphasize:**
- Parquet is columnar and compressed (much smaller than CSV)
- Partitioning enables partition pruning for faster reads
- `mode("overwrite")` is important for idempotent pipelines

**Verification:**
- Check that `output/transactions_partitioned/` contains year=XXXX/month=X folders
- File sizes should be smaller than original CSV

---

## Common Student Questions

### Q: Why is my Spark job slow?
**A:** Local mode uses limited resources. In production with a cluster, the same code runs much faster. Focus on correctness and patterns, not speed.

### Q: When should I use `collect()`?
**A:** Almost never on large data. Use `show()`, `take()`, or write to storage. Only `collect()` small aggregated results.

### Q: What's the difference between `select()` and `withColumn()`?
**A:** 
- `select()`: Choose specific columns (can add/transform)
- `withColumn()`: Add or replace a single column, keeping others

### Q: Why does Spark create so many output files?
**A:** One file per partition. Use `coalesce()` to reduce file count for small outputs.

---

## Stretch Goal Guidance

### Stretch 1: Window Functions

```python
from pyspark.sql.window import Window
from pyspark.sql.functions import sum as spark_sum

window_spec = Window.partitionBy("customer_id").orderBy("transaction_date").rowsBetween(Window.unboundedPreceding, 0)

df.withColumn("cumulative_spend", spark_sum("total_amount").over(window_spec))
```

### Stretch 2: Broadcast Join

```python
from pyspark.sql.functions import broadcast

# Broadcast small table
result = transactions.join(broadcast(products), "product_name")
```

### Stretch 3: Execution Plan Analysis

Have students compare:
```python
# Simple filter (no shuffle)
df.filter(col("amount") > 100).explain(True)

# GroupBy (shuffle)
df.groupBy("category").count().explain(True)
```

Look for "Exchange" in the plan — that indicates a shuffle.

---

## Assessment Criteria

| Criterion | Points | Description |
|-----------|--------|-------------|
| Data Loading | 10 | All datasets loaded with correct schemas |
| Transformations | 20 | Filters, selects, computed columns work correctly |
| Aggregations | 25 | Daily, category, and regional summaries correct |
| Joins | 25 | Filter-early pattern applied correctly |
| Output | 15 | Parquet files written and partitioned |
| Code Quality | 5 | Clean, readable code with appropriate comments |

**Total: 100 points**

---

## Wrap-Up Discussion (5 minutes)

After the lab, discuss:

1. **What was the most unintuitive part of Spark?**
   - Common: Lazy execution, immutable DataFrames

2. **How would this code change for a 100GB dataset?**
   - Answer: Same code, just run on a cluster with more resources

3. **When would you NOT use Spark?**
   - Answer: Small data (<10GB), interactive/ad-hoc analysis, when data is already in a warehouse

---

## Post-Lab Notes

- Students who finish early should attempt stretch goals
- Collect feedback on which concepts were most challenging
- Note any environment issues for future lab improvements
