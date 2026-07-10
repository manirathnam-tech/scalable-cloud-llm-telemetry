import json
import time
import random
import os
from datetime import datetime, timezone

# Create a directory to store our local logs for the Batch Layer to read
os.makedirs("local_data", exist_ok=True)

MODELS = ["llama-3-8b", "gpt-4-turbo", "claude-3-haiku"]
TENANTS = ["team-alpha", "team-beta", "team-security"]

def generate_telemetry():
    """Generates a single randomized LLM inference log."""
    model = random.choice(MODELS)
    # Simulate realistic token counts and latency based on the model
    prompt_tokens = random.randint(10, 800)
    completion_tokens = random.randint(10, 500)
    
    # Introduce occasional latency spikes (anomalies)
    if random.random() < 0.05: # 5% chance of a massive latency spike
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
    print("Starting local LLM telemetry generation... (Press Ctrl+C to stop)")
    
    # Create a unique file for this generation session
    filename = f"local_data/telemetry_{int(time.time())}.json"
    
    try:
        with open(filename, "w") as f:
            while True:
                log_entry = generate_telemetry()
                
                # Write to local file (for our Cold Path / Batch Layer later)
                f.write(json.dumps(log_entry) + "\n")
                f.flush()
                
                # Print to terminal so we can see it working
                print(f"Generated: {log_entry['tenant_id']} | {log_entry['model']} | {log_entry['latency_ms']}ms")
                
                # Sleep for a fraction of a second to simulate continuous streaming
                time.sleep(0.5) 
                
    except KeyboardInterrupt:
        print(f"\nStopped generation. Data saved to {filename}")
