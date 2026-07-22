import json
import time
from collections import deque
import boto3

STREAM_NAME = "llm-telemetry-stream"
REGION = "us-east-1"
LATENCY_THRESHOLD_MS = 2500.0  # Anomaly threshold
WINDOW_SIZE_SECONDS = 60

kinesis_client = boto3.client('kinesis', region_name=REGION)

def get_shard_iterator(shard_id):
    response = kinesis_client.get_shard_iterator(
        StreamName=STREAM_NAME,
        ShardId=shard_id,
        ShardIteratorType='LATEST'
    )
    return response['ShardIterator']

def run_speed_layer():
    print(f"Starting Speed Layer consumer for stream: {STREAM_NAME}")
    
    # Get shard information
    stream_desc = kinesis_client.describe_stream(StreamName=STREAM_NAME)
    shard_id = stream_desc['StreamDescription']['Shards'][0]['ShardId']
    
    shard_iterator = get_shard_iterator(shard_id)
    recent_latencies = deque()

    print("Listening for real-time telemetry and monitoring 60-second latency window...")
    
    try:
        while True:
            response = kinesis_client.get_records(ShardIterator=shard_iterator, Limit=100)
            shard_iterator = response.get('NextShardIterator')
            records = response.get('Records', [])
            
            current_time = time.time()
            
            for record in records:
                try:
                    payload = json.loads(record['Data'].decode('utf-8'))
                    latency = float(payload.get('latency_ms', 0))
                    tenant = payload.get('tenant_id', 'unknown')
                    model = payload.get('model', 'unknown')
                    
                    # Add to sliding window (store timestamp and latency)
                    recent_latencies.append((current_time, latency))
                    
                    # Check individual request anomaly
                    if latency > LATENCY_THRESHOLD_MS:
                        print(f" [ALERT] Latency Anomaly Detected! Tenant: {tenant} | Model: {model} | Latency: {latency}ms (Threshold: {LATENCY_THRESHOLD_MS}ms)")
                        
                except Exception as e:
                    continue
            
            # Prune sliding window (remove records older than 60 seconds)
            while recent_latencies and (current_time - recent_latencies[0][0]) > WINDOW_SIZE_SECONDS:
                recent_latencies.popleft()
                
            # Calculate moving average
            if recent_latencies:
                avg_latency = sum(lat for _, lat in recent_latencies) / len(recent_latencies)
                print(f"[Speed Layer] Active Window Size: {len(recent_latencies)} requests | Moving Avg Latency: {avg_latency:.2f}ms")
                
            time.sleep(2) # Polling interval
            
    except KeyboardInterrupt:
        print("Speed layer stopped by user.")

if __name__ == "__main__":
    run_speed_layer()
