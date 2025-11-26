import requests
import json
import time
from kafka import KafkaProducer
from datetime import datetime
import sqlite3
import os

# eBird API key
EBIRD_API_KEY = "b91qtjeggi36"

# eBird API URL (Canada recent observations)
EBIRD_API_URL = "https://api.ebird.org/v2/data/obs/CA/recent?back=1"

# Kafka broker address
BOOTSTRAP_SERVERS = "localhost:9092"

# Kafka topic name
TOPIC_NAME = "ebird.ca.raw"

# SQLite DB file
DB_PATH = "/home/ubuntu/sent_keys.db"

# Init SQLite
def init_db():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    # Create table if not exists
    cur.execute("""
        CREATE TABLE IF NOT EXISTS sent_keys_ca (
            key TEXT PRIMARY KEY
        )
    """)
    conn.commit()
    return conn

# Create unique key for each record
def make_unique_key(r):
    return f"{r.get('subId','NA')}_{r.get('comName','NA')}_{r.get('lat','NA')}_{r.get('lng','NA')}_{r.get('obsDt','NA')}"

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

    # If obsDt is missing OR does not contain a space,
    # it means there is no time (e.g., "2025-11-05").
    # We skip (remove) this record by returning None.
    if not obs or " " not in obs:
        return None

    # Convert to ISO8601 format: "YYYY-MM-DDTHH:MM:SS"
    # Example: "2025-11-19 17:44" -> "2025-11-19T17:44:00"
    obs = obs.replace(" ", "T") + ":00"

    # Return a smaller, cleaner record
    return {
        "comName": r.get("comName"),   # common English name of the bird
        "sciName": r.get("sciName"),   # scientific Latin name of the bird
        "locName": r.get("locName"),   # name or description of the observation location
        "obsDt": obs,  # ← ISO8601     # date and time when the bird was observed
        "howMany": r.get("howMany"),   # number of birds observed
        "lat": r.get("lat"),           # latitude of the observation point
        "lng": r.get("lng"),           # longitude of the observation point
        "subId": r.get("subId")        # ID of the checklist (one birdwatching report)
    }

# Create current timestamp string for logs
def now():
    # Format: "YYYY-MM-DD HH:MM:SS"
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

# Create a Kafka producer
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

conn = init_db()
cur = conn.cursor()

# Main loop
while True:
    print(f"[CA][{now()}] Fetching eBird data")
    # Call eBird API
    data = fetch_data()

    print(f"[CA][{now()}] Cleaning {len(data)} records")

    # Clean all records from the API
    cleaned = []
    for d in data:
        c = clean_record(d)

        # Only keep the record if clean_record() did NOT return None.
        if c is not None:
            cleaned.append(c)

    new_count = 0

    for item in cleaned:
        uk = make_unique_key(item)

        # Try to insert; if duplicate, it will be ignored
        cur.execute("INSERT OR IGNORE INTO sent_keys_ca (key) VALUES (?)", (uk,))
        if cur.rowcount > 0:  # rowcount > 0 → new key added
            producer.send(TOPIC_NAME, value=item)
            new_count += 1

    conn.commit()
    producer.flush()

    print(f"[CA][{now()}] Sent {new_count} new records")
    print(f"[CA][{now()}] Waiting 30 mins…\n")

    # Sleep for 30 minutes (1800 seconds)
    time.sleep(1800)
