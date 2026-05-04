from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("BankFraudDetection") \
    .getOrCreate()

# Read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "bank-transactions") \
    .load()

# Convert Kafka value to string
data = df.selectExpr("CAST(value AS STRING)")

# Schema
schema = StructType([
    StructField("account_id", IntegerType()),
    StructField("amount", IntegerType()),
    StructField("type", StringType()),
    StructField("location", StringType()),
    StructField("timestamp", DoubleType())
])

# Parse JSON
parsed = data.select(from_json(col("value"), schema).alias("data")).select("data.*")

# Fraud rule
fraud = parsed.filter(col("amount") > 30000)

# Output

query = fraud.writeStream \
    .format("parquet") \
    .option("path", "s3://banking-fraud-demo-98765/fraud-data/") \
    .option("checkpointLocation", "s3://banking-fraud-demo-98765/checkpoint/") \
    .outputMode("append") \
    .start()



query.awaitTermination()
