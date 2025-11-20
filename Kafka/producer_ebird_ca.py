import requests
import json
import time
from kafka import KafkaProducer
from datetime import datetime
import os

# eBird API key
EBIRD_API_KEY = "b91qtjeggi36"

# eBird API URL (Canada recent observations)
EBIRD_API_URL = "https://api.ebird.org/v2/data/obs/CA/recent?back=1"

# Kafka broker address
BOOTSTRAP_SERVERS = "localhost:9092"

# Kafka topic name
TOPIC_NAME = "ebird.ca.raw"

# Create a Kafka producer
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# File path to store the latest observation time
LAST_SEEN_FILE = "/home/ubuntu/last_seen.txt"

# Call eBird API and return JSON list
def fetch_data():
    # eBird API requires an auth header with the API key.
    headers = {"X-eBirdApiToken": EBIRD_API_KEY}
    # Send GET request to the API.
    response = requests.get(EBIRD_API_URL, headers=headers)

    # If successful, return JSON list
    if response.status_code == 200:
        return response.json()
    else:
        # If there is an error, print it and return empty list.
        print("API error:", response.text)
        return []

# Pick only the fields we need
def clean_record(r):
    # obsDt: "2025-11-19 17:44"
    obs = r.get("obsDt")

    # Convert to ISO8601 format: "YYYY-MM-DDTHH:MM:SS"
    # Example: "2025-11-19 17:44" -> "2025-11-19T17:44:00"
    if obs and " " in obs:
        obs = obs.replace(" ", "T") + ":00"

    # Return a smaller, cleaner record
    return {
        "comName": r.get("comName"),   # common English name of the bird
        "sciName": r.get("sciName"),   # scientific Latin name of the bird
        "locName": r.get("locName"),   # name or description of the observation location
        "obsDt": obs,  # ← ISO8601     # date and time when the bird was observed
        "howMany": r.get("howMany"),   # number of birds observed
        "lat": r.get("lat"),           # latitude of the observation point
        "lng": r.get("lng")            # longitude of the observation point
    }

# Create current timestamp string for logs
def now():
    # Format: "YYYY-MM-DD HH:MM:SS"
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def load_last_seen():
    """
    Read last seen observation time from file.
    - If file exists: read from file and parse as datetime.
    - If file does not exist: return a very old date (year 2000).
    """

    # Check if the file exists on disk
    if os.path.exists(LAST_SEEN_FILE):
        with open(LAST_SEEN_FILE, "r") as f:
            # Read text -> strip spaces/newlines -> convert to datetime
            return datetime.fromisoformat(f.read().strip())

    # If there is no file yet, start from a very old time.
    return datetime.fromisoformat("2000-01-01T00:00:00")

def save_last_seen(ts):
    """
    Save the latest observation time to file.
    - ts is a datetime object.
    - We store it as ISO string, e.g. "2025-11-20T08:30:39".
    """
    with open(LAST_SEEN_FILE, "w") as f:
        f.write(ts.isoformat())

# Main loop
while True:
    # Load last_seen from file (or default old value)
    last_seen = load_last_seen()
    # We will update this while we process new records
    new_last_seen = last_seen

    print(f"[CA][{now()}] Fetching eBird data")
    # Step 1: Call eBird API
    data = fetch_data()

    print(f"[CA][{now()}] Cleaning {len(data)} records")

    # Step 2: Clean all records from the API
    cleaned = [clean_record(d) for d in data]

    print(f"[CA][{now()}] Sending {len(cleaned)} cleaned records to Kafka")

    # Step 3: Send only NEW records to Kafka
    for item in cleaned:
        # Parse observation time from string to datetime object
        # item["obsDt"] is in ISO8601 format now
        obs_time = datetime.fromisoformat(item["obsDt"])

        # Only send record if its obsDt is strictly newer than last_seen
        if obs_time > last_seen:
            # Send message to Kafka topic.
            # - value is JSON-encoded bird record
            producer.send(TOPIC_NAME, value=item)

            # Update the new_last_seen to the max timestamp we see
            new_last_seen = max(new_last_seen, obs_time)

    # Force all buffered messages to be sent to Kafka
    producer.flush()

    # Save the latest observation time so next run starts from here
    save_last_seen(new_last_seen)

    print(f"[CA][{now()}] Done. Waiting 30 mins\n")

    # Sleep for 30 minutes (1800 seconds)
    time.sleep(1800)
