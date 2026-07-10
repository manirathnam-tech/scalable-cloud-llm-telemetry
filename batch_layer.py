from pyspark.sql import SparkSession
import pyspark.sql.functions as F

def run_batch_job():
    # Initialize Spark Session (Simulating our EMR Cluster)
    spark = SparkSession.builder \
        .appName("LLM-Telemetry-Batch-Layer") \
        .master("local[*]") \
        .getOrCreate()
    
    # Suppress chatty Spark logs so we can see our results clearly
    spark.sparkContext.setLogLevel("WARN")
    
    print("Reading historical telemetry from local_data/ ...")
    
    # Read all JSON files in the directory
    try:
        df = spark.read.json("local_data/*.json")
    except Exception as e:
        print("Error reading data. Did you run mock_llm_producer.py first?")
        return

    # Phase 2 Requirement: Compute a meaningful aggregate over full history
    batch_view = df.groupBy("tenant_id", "model").agg(
        F.sum("total_tokens").alias("total_tokens_consumed"),
        F.avg("latency_ms").alias("avg_latency_ms"),
        F.max("latency_ms").alias("max_latency_ms"),
        F.count("*").alias("total_requests")
    ).orderBy(F.desc("total_tokens_consumed"))
    
    print("\n--- BATCH VIEW: Historical Usage & Cost Aggregation ---")
    batch_view.show()

    # Write output to a local folder (This simulates writing our final views to Amazon S3)
    output_path = "local_output/batch_views"
    print(f"Writing batch view to {output_path} (Parquet format)...")
    
    batch_view.write.mode("overwrite").parquet(output_path)
    
    print("Batch job complete!")
    spark.stop()

if __name__ == "__main__":
    run_batch_job()
