import json
import time
import os
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

BOOT = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("INPUT_TOPIC", "salesforce_myleads")

conf = {
    "bootstrap.servers": BOOT,
    "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
}

p = Producer(conf)

while True:
    full_name = input("Enter Full Name: ")
    company = input("Enter Company: ")
    email = input("Enter Email: ")

    data = {
        "full_name": full_name,
        "company": company,
        "email": email,
        "timestamp": time.time()   
    }

    p.produce(TOPIC, json.dumps(data).encode("utf-8"))
    p.flush()

    print("Sent:", data)

    cont = input("Send another? (y/n): ")
    if cont.lower() != 'y':
        break