import json
import time
import random
from datetime import datetime, timezone
import boto3

# Initialize Kinesis client 
kinesis_client = boto3.client('kinesis', region_name='us-east-1')
STREAM_NAME = 'llm-telemetry-stream'

MODELS = ["llama-3-8b", "gpt-4-turbo", "claude-3-haiku"]
TENANTS = ["team-alpha", "team-beta", "team-security"]

def generate_telemetry():
    """Generates a single randomized LLM inference log."""
    model = random.choice(MODELS)
    prompt_tokens = random.randint(10, 800)
    completion_tokens = random.randint(10, 500)
    
    if random.random() < 0.05: 
        latency_ms = random.randint(3000, 8000)
    else:
        latency_ms = random.randint(200, 1200)

    return {
        "timestamp": datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
        "tenant_id": random.choice(TENANTS),
        "model": model,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
        "latency_ms": latency_ms
    }

if __name__ == "__main__":
    print(f"🚀 Starting MASSIVE TRAFFIC SPIKE to {STREAM_NAME}... (Press Ctrl+C to stop)")
    print("Hold onto your hats, we are flooding the stream!")
    
    record_count = 0
    
    try:
        while True:
            log_entry = generate_telemetry()
            
            # Push the data directly to AWS Kinesis
            response = kinesis_client.put_record(
                StreamName=STREAM_NAME,
                Data=json.dumps(log_entry),
                PartitionKey=log_entry['tenant_id'] 
            )
            
            record_count += 1
            
            # Only print every 100 records to prevent terminal UI bottleneck
            if record_count % 100 == 0:
                print(f"🔥 Pumping data... Successfully sent {record_count} records so far.")
            
            # Minimal sleep to flood the stream (100 records per second)
            time.sleep(0.01) 
                
    except KeyboardInterrupt:
        print(f"\n🛑 Spike stopped. Total records blasted into Kinesis: {record_count}")
    except Exception as e:
        print(f"\nAWS Error: {e}")
        print("Check your ~/.aws/credentials file and ensure your Learner Lab is currently running!")
