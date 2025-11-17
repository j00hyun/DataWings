import requests
import json
import time
from kafka import KafkaProducer
from datetime import datetime
import os

# eBird API key
EBIRD_API_KEY = "b91qtjeggi36"

# eBird API URL (Canada recent observations)
EBIRD_API_URL = "https://api.ebird.org/v2/data/obs/CA/recent?back=30"

# Kafka broker address (EC2 public IP)
BOOTSTRAP_SERVERS = "18.237.156.182:9092"

# Kafka topic name
TOPIC_NAME = "ebird.ca.raw"

# Create a Kafka producer
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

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
    return {
        "comName": r.get("comName"),   # common English name of the bird
        "sciName": r.get("sciName"),   # scientific Latin name of the bird
        "locName": r.get("locName"),   # name or description of the observation location
        "obsDt": r.get("obsDt"),       # date and time when the bird was observed
        "howMany": r.get("howMany"),   # number of birds observed
        "lat": r.get("lat"),           # latitude of the observation point
        "lng": r.get("lng")            # longitude of the observation point
    }

# Create current timestamp for logs
def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

# Make an unique key for each data
def make_key(r):
    return f"{r.get('comName','NA')}_{r.get('obsDt','NA')}_{r.get('lat','NA')}_{r.get('lng','NA')}"

# Main loop
while True:
    print(f"[CA][{now()}] Fetching eBird data")
    data = fetch_data()

    print(f"[CA][{now()}] Cleaning {len(data)} records")

    # Clean records
    cleaned = [clean_record(d) for d in data]

    print(f"[CA][{now()}] Sending {len(cleaned)} cleaned records to Kafka")

    # Send cleaned data
    for item in cleaned:
        key = make_key(item)

        producer.send(
            TOPIC_NAME,
            key=key.encode("utf-8"),
            value=item
        )

    producer.flush()
    print(f"[CA][{now()}] Done. Waiting 30 mins\n")

    time.sleep(1800)
