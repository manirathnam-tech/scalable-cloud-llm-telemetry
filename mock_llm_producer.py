import json
import time
import random
from datetime import datetime, timezone
import boto3

# Initialize Kinesis client (Ensure the region matches your Learner Lab, usually us-east-1)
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
    print(f"Starting cloud LLM telemetry generation to {STREAM_NAME}... (Press Ctrl+C to stop)")
    
    try:
        while True:
            log_entry = generate_telemetry()
            
            # Push the data directly to AWS Kinesis
            response = kinesis_client.put_record(
                StreamName=STREAM_NAME,
                Data=json.dumps(log_entry),
                PartitionKey=log_entry['tenant_id'] # Groups data by tenant
            )
            
            print(f"Sent to AWS: {log_entry['tenant_id']} | {log_entry['latency_ms']}ms | ShardId: {response['SequenceNumber']}")
            time.sleep(0.5) 
                
    except KeyboardInterrupt:
        print("\nStopped cloud generation.")
    except Exception as e:
        print(f"\nAWS Error: {e}")
        print("Check your ~/.aws/credentials file and ensure your Learner Lab is currently running!")
