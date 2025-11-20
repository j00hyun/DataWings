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

# Kafka broker address (EC2 public IP)
BOOTSTRAP_SERVERS = "localhost:9092"

# Kafka topic name
TOPIC_NAME = "ebird.ca.raw"

# Create a Kafka producer
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

LAST_SEEN_FILE = "/home/ubuntu/last_seen.txt"

# Call eBird API and return JSON list
def fetch_data():
    headers = {"X-eBirdApiToken": EBIRD_API_KEY}
    response = requests.get(EBIRD_API_URL, headers=headers)

    # If successful, return JSON list
    if response.status_code == 200:
        return response.json()
    else:
        print("API error:", response.text)
        return []

# Pick only the fields we need
def clean_record(r):
    # obsDt: "2025-11-19 17:44"
    obs = r.get("obsDt")

    # Change to ISO8601
    if obs and " " in obs:
        obs = obs.replace(" ", "T") + ":00"

    return {
        "comName": r.get("comName"),   # common English name of the bird
        "sciName": r.get("sciName"),   # scientific Latin name of the bird
        "locName": r.get("locName"),   # name or description of the observation location
        "obsDt": obs,  # ← ISO8601     # date and time when the bird was observed
        "howMany": r.get("howMany"),   # number of birds observed
        "lat": r.get("lat"),           # latitude of the observation point
        "lng": r.get("lng")            # longitude of the observation point
    }

# Create current timestamp for logs
def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def load_last_seen():
    if os.path.exists(LAST_SEEN_FILE):
        with open(LAST_SEEN_FILE, "r") as f:
            return datetime.fromisoformat(f.read().strip())
    return datetime.fromisoformat("2000-01-01T00:00:00")

def save_last_seen(ts):
    with open(LAST_SEEN_FILE, "w") as f:
        f.write(ts.isoformat())

# Main loop
while True:
    last_seen = load_last_seen()
    new_last_seen = last_seen

    print(f"[CA][{now()}] Fetching eBird data")
    data = fetch_data()

    print(f"[CA][{now()}] Cleaning {len(data)} records")

    # Clean records
    cleaned = [clean_record(d) for d in data]

    print(f"[CA][{now()}] Sending {len(cleaned)} cleaned records to Kafka")

    # Send cleaned data
    for item in cleaned:
        obs_time = datetime.fromisoformat(item["obsDt"])

        if obs_time > last_seen:
            producer.send(TOPIC_NAME, value=item)
            new_last_seen = max(new_last_seen, obs_time)

    producer.flush()
    save_last_seen(new_last_seen)

    print(f"[CA][{now()}] Done. Waiting 30 mins\n")

    time.sleep(1800)
