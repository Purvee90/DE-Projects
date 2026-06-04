import argparse
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, sha2, row_number, to_timestamp, lit
from pyspark.sql.window import Window

def process_bronze_to_silver(processing_path, silver_path):
    spark = SparkSession.builder \
        .appName("BronzeToSilver_BankingEDL") \
        .getOrCreate()
        
    print(f"Reading valid raw JSON data from: {processing_path}")

    # 1. Explicit Schema Definition (Avoids inferSchema performance hit on 100GB+ datasets)
    # Note: Flattening the nested JSON structure directly in the schema parsing where possible
    json_schema = StructType([
        StructField("event_metadata", StructType([
            StructField("event_id", StringType(), True),
            StructField("ingestion_timestamp_ist", StringType(), True),
            StructField("source_system", StringType(), True)
        ]), True),
        StructField("transaction_payload", StructType([
            StructField("core_details", StructType([
                StructField("transaction_id", StringType(), True),
                StructField("timestamp_ist", StringType(), True),
                StructField("amount", DoubleType(), True),
                StructField("currency", StringType(), True),
                StructField("transaction_type", StringType(), True)
            ]), True),
            StructField("customer_info", StructType([
                StructField("account_number", StringType(), True),
                StructField("personal_details", StructType([
                    StructField("name", StringType(), True),
                    StructField("ssn", StringType(), True)
                ]), True)
            ]), True),
            StructField("merchant_info", StructType([
                StructField("category", StringType(), True),
                StructField("merchant_name", StringType(), True)
            ]), True)
        ]), True)
    ])

    # Read JSON
    try:
        raw_df = spark.read.schema(json_schema).json(processing_path)
    except Exception as e:
        print(f"Error reading JSON from {processing_path}. Ensure data exists and passed quality gates. Error: {e}")
        return

    if raw_df.rdd.isEmpty():
        print(f"No data found in {processing_path}. Exiting.")
        return

    # 2. Flatten and Select
    flat_df = raw_df.select(
        col("transaction_payload.core_details.transaction_id").alias("transaction_id"),
        col("transaction_payload.core_details.timestamp_ist").alias("timestamp_ist"),
        col("transaction_payload.core_details.amount").alias("amount"),
        col("transaction_payload.core_details.transaction_type").alias("transaction_type"),
        col("transaction_payload.customer_info.account_number").alias("account_number"),
        col("transaction_payload.customer_info.personal_details.ssn").alias("customer_ssn"),
        col("transaction_payload.merchant_info.category").alias("merchant_category")
    )

    # Cast timestamp
    flat_df = flat_df.withColumn("timestamp", to_timestamp(col("timestamp_ist")))

    # 3. Deduplication (Global window function over transaction_id)
    # This handles network retries by keeping only the most recent event for a given transaction_id
    window_spec = Window.partitionBy("transaction_id").orderBy(col("timestamp").desc())
    dedup_df = flat_df.withColumn("rn", row_number().over(window_spec)) \
                      .filter(col("rn") == 1) \
                      .drop("rn")

    # 4. PII Masking (Security Requirement for Silver layer)
    # We hash the account number and SSN using SHA-256
    secure_df = dedup_df.withColumn("account_number_hash", sha2(col("account_number"), 256)) \
                        .withColumn("customer_ssn_hash", sha2(col("customer_ssn"), 256)) \
                        .drop("account_number", "customer_ssn")

    print(f"Writing transformed and secured data to Silver layer: {silver_path}")
    
    # Write to Silver layer (Parquet format)
    secure_df.write \
        .mode("overwrite") \
        .parquet(silver_path)
        
    print("Bronze to Silver processing complete.")
    spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--processing_path", type=str, default="../landing_zone/processing/*.json")
    parser.add_argument("--silver_path", type=str, default="../landing_zone/silver/transactions")
    args = parser.parse_args()
    
    process_bronze_to_silver(args.processing_path, args.silver_path)
