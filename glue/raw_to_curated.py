
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col, to_timestamp, year, month, dayofmonth, trim
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType
)

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "RAW_PATH", "CURATED_PATH", "QUARANTINE_PATH"]
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.session.timeZone", "UTC")

schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("store_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("transaction_status", StringType(), True),
    StructField("transaction_timestamp", StringType(), True)
])

# Read raw JSON data
df = spark.read.schema(schema).json(args["RAW_PATH"])

# Normalize string fields
string_columns = [
    "transaction_id", "customer_id", "product_id",
    "product_category", "store_id",
    "payment_method", "transaction_status"
]

for name in string_columns:
    df = df.withColumn(name, trim(col(name)))

# Parse timestamp
df = df.withColumn(
    "transaction_timestamp",
    to_timestamp(col("transaction_timestamp"))
)

# Validate required fields
valid_condition = (
    col("transaction_id").isNotNull() &
    col("product_id").isNotNull() &
    col("store_id").isNotNull() &
    col("quantity").isNotNull() &
    (col("quantity") > 0) &
    col("unit_price").isNotNull() &
    (col("unit_price") >= 0) &
    col("transaction_timestamp").isNotNull() &
    col("transaction_status").isin(
        "Completed", "Cancelled", "Refunded"
    )
)

valid_df = df.filter(valid_condition)
invalid_df = df.filter(~valid_condition)

# Calculate transaction amount
valid_df = valid_df.withColumn(
    "total_amount",
    col("quantity") * col("unit_price")
)

# Create date partitions
valid_df = (
    valid_df
    .withColumn("year", year(col("transaction_timestamp")))
    .withColumn("month", month(col("transaction_timestamp")))
    .withColumn("day", dayofmonth(col("transaction_timestamp")))
)

# Write curated Parquet data
(
    valid_df.write
    .mode("append")
    .format("parquet")
    .option("compression", "snappy")
    .partitionBy("year", "month", "day")
    .save(args["CURATED_PATH"])
)

# Save invalid records
if invalid_df.limit(1).count() > 0:
    (
        invalid_df.write
        .mode("append")
        .format("json")
        .save(args["QUARANTINE_PATH"])
    )

job.commit()
