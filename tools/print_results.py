import json
import time
import os
import csv
from confluent_kafka import Consumer
from dotenv import load_dotenv

load_dotenv()

BOOT = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("OUTPUT_TOPIC", "salesforce_icebreakers")

consumer = Consumer({
    "bootstrap.servers": BOOT,
    "group.id": "printer",
    "auto.offset.reset": "earliest"
})

consumer.subscribe([TOPIC])

print("Consuming results from", TOPIC)

# Create metrics file if not exists
if not os.path.exists("metrics.csv"):
    with open("metrics.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["Message_No", "Producer_Time", "Consumer_Time", "Latency"])

msg_count = 0

print("\n---------------------------------------------------------------")
print("Message_No | Producer_Time | Consumer_Time | Latency(sec)")
print("---------------------------------------------------------------")

while True:

    msg = consumer.poll(1.0)

    if not msg:
        continue

    if msg.error():
        print("Err:", msg.error())
        continue

    data = json.loads(msg.value().decode())

    producer_time = data.get("timestamp", time.time())
    consumer_time = time.time()

    latency = consumer_time - producer_time

    msg_count += 1

    # Print table row
    print(f"{msg_count:^10} | {producer_time:.4f} | {consumer_time:.4f} | {latency:.4f}")

    # Save to CSV
    with open("metrics.csv", "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([msg_count, producer_time, consumer_time, latency])