import urllib.request
import concurrent.futures
import time
import json
import statistics

# Configuration
BASE_URL = "http://localhost:8000"
TOTAL_REQUESTS = 500  # Number of total requests to send
CONCURRENT_USERS = 50  # Number of concurrent connections

def make_request(url):
    """Makes a single HTTP GET request and returns the latency."""
    start_time = time.time()
    try:
        # We use standard urllib to avoid requiring external libraries like 'requests'
        req = urllib.request.Request(url)
        with urllib.request.urlopen(req) as response:
            status = response.getcode()
            response.read() # Read the body to fully complete the request
            
        latency = time.time() - start_time
        return {"status": status, "latency": latency, "error": None}
    except urllib.error.URLError as e:
        latency = time.time() - start_time
        return {"status": None, "latency": latency, "error": str(e)}
    except Exception as e:
        latency = time.time() - start_time
        return {"status": None, "latency": latency, "error": str(e)}

def run_load_test():
    print(f"Starting load test on {BASE_URL}")
    print(f"Total Requests: {TOTAL_REQUESTS}")
    print(f"Concurrent Users: {CONCURRENT_USERS}")
    print("-" * 50)
    
    # We want to test the /book endpoint mainly because it interacts with Azure Event Hub
    urls_to_test = [f"{BASE_URL}/book" for _ in range(TOTAL_REQUESTS)]
    
    results = []
    
    start_time = time.time()
    
    # Use ThreadPoolExecutor for concurrent requests
    with concurrent.futures.ThreadPoolExecutor(max_workers=CONCURRENT_USERS) as executor:
        # Map the make_request function to our URLs
        future_to_url = {executor.submit(make_request, url): url for url in urls_to_test}
        
        for i, future in enumerate(concurrent.futures.as_completed(future_to_url)):
            res = future.result()
            results.append(res)
            
            # Print progress
            if (i + 1) % 50 == 0:
                print(f"Completed {i + 1}/{TOTAL_REQUESTS} requests...")
                
    total_time = time.time() - start_time
    
    # Analyze results
    success_count = sum(1 for r in results if r["status"] == 200)
    failed_count = TOTAL_REQUESTS - success_count
    
    latencies = [r["latency"] for r in results if r["status"] == 200]
    
    print("-" * 50)
    print("LOAD TEST RESULTS:")
    print("-" * 50)
    print(f"Total Time Taken:     {total_time:.2f} seconds")
    print(f"Requests Per Second:  {TOTAL_REQUESTS / total_time:.2f} RPS")
    print(f"Successful Requests:  {success_count}")
    print(f"Failed Requests:      {failed_count}")
    
    if latencies:
        print(f"\nLatency Metrics (Successful Requests):")
        print(f"Average Latency:      {statistics.mean(latencies):.4f} seconds")
        print(f"Min Latency:          {min(latencies):.4f} seconds")
        print(f"Max Latency:          {max(latencies):.4f} seconds")
        print(f"Median Latency:       {statistics.median(latencies):.4f} seconds")
        
        # Calculate 95th percentile if possible
        try:
            p95 = statistics.quantiles(latencies, n=100)[94]
            print(f"95th Percentile:      {p95:.4f} seconds")
        except:
            pass
            
    if failed_count > 0:
        print("\nErrors encountered:")
        # Show a sample of unique errors
        errors = set(r["error"] for r in results if r["error"])
        for e in errors:
            print(f"- {e}")

if __name__ == "__main__":
    # Make sure the server is running before executing this!
    run_load_test()
