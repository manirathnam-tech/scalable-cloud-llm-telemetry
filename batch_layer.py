from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, avg, max, count

def run_batch_job():
    # Initialize Spark Session for the cloud
    spark = SparkSession.builder \
        .appName("LLM_Telemetry_Batch_Cloud") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print("Reading raw telemetry from S3 Data Lake...")
    # Target the 2026 folder to read Firehose logs while ignoring Athena metadata
    input_path = "s3://llm-telemetry-raw-lake-1311/2026/*/*/*/*"
    
    try:
        df = spark.read.json(input_path)
        
        print("Aggregating historical usage and costs...")
        batch_view = df.groupBy("tenant_id", "model").agg(
            sum("total_tokens").alias("total_tokens_consumed"),
            avg("latency_ms").alias("avg_latency_ms"),
            max("latency_ms").alias("max_latency_ms"),
            count("*").alias("total_requests")
        )

        # Write the results back to S3 as highly optimized Parquet files
        output_path = "s3://llm-telemetry-raw-lake-1311/batch-output/tenant_usage/"
        print(f"Writing optimized batch view to {output_path} ...")
        
        batch_view.write.mode("overwrite").parquet(output_path)
        
        print("Batch job complete!")
        
    except Exception as e:
        print(f"Error processing batch: {e}")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    run_batch_job()
