import json
import time
import random
import os
from dotenv import load_dotenv
from azure.eventhub import EventHubProducerClient, EventData

# Import the data generator from your existing code
from data import generate_uber_ride_confirmation

# Load environment variables
load_dotenv()
CONNECTION_STRING = os.getenv("CONNECTION_STRING")
EVENT_HUBNAME = os.getenv("EVENT_HUBNAME")

def start_live_traffic_simulator():
    """
    Simulates a live production environment by continuously generating 
    FRESH, completely unique ride data and streaming it to Azure Event Hub.
    This guarantees NO duplicates with your existing bulk_rides data.
    """
    print("Connecting to Azure Event Hub...")
    
    try:
        # Initialize the Producer Client ONCE (Persistent Connection)
        # This is how real production apps maintain high throughput
        producer = EventHubProducerClient.from_connection_string(
            CONNECTION_STRING,
            eventhub_name=EVENT_HUBNAME
        )
    except Exception as e:
        print(f"Failed to connect to Azure Event Hub: {e}")
        return

    print("Starting continuous live traffic stream... (Press CTRL+C to stop)")
    print("-" * 50)
    
    count = 0
    try:
        with producer:
            while True:
                # 1. Generate completely NEW data on the fly (never duplicates)
                fresh_ride = generate_uber_ride_confirmation()
                
                # 2. Create a batch and add the new record
                event_batch = producer.create_batch()
                event_batch.add(EventData(json.dumps(fresh_ride)))
                
                # 3. Send the batch to Azure Event Hub
                producer.send_batch(event_batch)
                
                count += 1
                
                # 4. Simulate real-world, unpredictable organic traffic
                # Traffic arrives at random intervals (between 100ms and 1 second)
                delay = random.uniform(0.1, 1.0)
                time.sleep(delay)
                
                if count % 10 == 0:
                    print(f"[{time.strftime('%H:%M:%S')}] Streamed {count} fresh live rides to Azure Event Hub...")
                    
    except KeyboardInterrupt:
        print("\nLive traffic stream manually stopped by user.")
    except Exception as e:
        print(f"\nAn error occurred during streaming: {e}")
    finally:
        print("-" * 50)
        print(f"Stream Ended. Total fresh rides pushed: {count}")

if __name__ == "__main__":
    start_live_traffic_simulator()
