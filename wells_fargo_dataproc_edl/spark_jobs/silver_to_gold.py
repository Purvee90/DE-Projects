import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, count, to_date

def process_silver_to_gold(silver_path, gold_path):
    spark = SparkSession.builder \
        .appName("SilverToGold_BankingEDL") \
        .getOrCreate()
        
    print(f"Reading Silver Parquet data from: {silver_path}")

    try:
        silver_df = spark.read.parquet(silver_path)
    except Exception as e:
        print(f"Error reading Silver data: {e}")
        return

    # Extract just the date for partitioning/aggregation
    silver_df = silver_df.withColumn("transaction_date", to_date(col("timestamp")))

    # 1. Aggregation: Daily Transaction Volumes & Fraud Risk Baseline
    # Group by Date, Merchant Category, and Transaction Type
    print("Calculating daily transaction aggregates...")
    daily_agg_df = silver_df.groupBy("transaction_date", "merchant_category", "transaction_type") \
                            .agg(
                                count("transaction_id").alias("total_transaction_count"),
                                _sum("amount").alias("total_amount_inr")
                            )

    # 2. Handling Late-Arriving Data (Incremental Upsert/MERGE)
    # In a production GCP environment, this layer writes directly to BigQuery using the BigQuery connector
    # with `write.format("bigquery").option("writeMethod", "merge")`. 
    # For this local simulation, we write as partitioned parquet using mode("overwrite") on specific partitions.
    
    print(f"Writing Gold layer aggregates to: {gold_path} (Partitioned by transaction_date)")
    
    # Production BigQuery equivalent:
    # daily_agg_df.write \
    #   .format("bigquery") \
    #   .option("table", "project.dataset.gold_daily_transactions") \
    #   .option("writeMethod", "merge") \
    #   .option("mergeField", "transaction_date, merchant_category, transaction_type") \
    #   .mode("append") \
    #   .save()

    # Local simulation (Partition overwrite allows updating historical dates if late data arrives)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    
    daily_agg_df.write \
        .mode("overwrite") \
        .partitionBy("transaction_date") \
        .parquet(gold_path)
        
    print("Silver to Gold processing complete.")
    spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver_path", type=str, default="../landing_zone/silver/transactions")
    parser.add_argument("--gold_path", type=str, default="../landing_zone/gold/daily_aggregates")
    args = parser.parse_args()
    
    process_silver_to_gold(args.silver_path, args.gold_path)
