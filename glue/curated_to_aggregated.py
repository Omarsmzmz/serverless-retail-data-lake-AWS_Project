
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    countDistinct,
    avg
)

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "CURATED_PATH", "AGGREGATED_PATH"]
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Read curated Parquet datasets
df = spark.read.parquet(args["CURATED_PATH"])

# Include completed transactions only
sales_df = df.filter(
    col("transaction_status") == "Completed"
)

# Aggregate sales by date, store and category
aggregated_df = (
    sales_df
    .groupBy(
        "year",
        "month",
        "day",
        "store_id",
        "product_category"
    )
    .agg(
        spark_sum("total_amount").alias("total_revenue"),
        spark_sum("quantity").alias("units_sold"),
        countDistinct("transaction_id").alias(
            "total_transactions"
        ),
        countDistinct("customer_id").alias(
            "unique_customers"
        ),
        avg("total_amount").alias(
            "average_transaction_value"
        )
    )
)

# Write aggregated Parquet datasets
(
    aggregated_df.write
    .mode("overwrite")
    .format("parquet")
    .option("compression", "snappy")
    .partitionBy("year", "month")
    .save(args["AGGREGATED_PATH"])
)

job.commit()
