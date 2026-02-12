import json
import random
import time
from datetime import datetime, timedelta
import uuid
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "host.docker.internal:29092"
Topic_NAME = "raw_events"

Producer = KafkaProducer(
    bootstrap_servers= BOOTSTRAP_SERVERS,
    key_serializer = lambda k: k.encode('utf-8') if k else None,
    value_serializer = lambda v: json.dumps(v).encode('utf-8')
)

EVENT_TYPES = ["PAGE_VIEW", "ADD_TO_CART", "PURCHASE"]
INVALID_EVENTE_TYPES = ["CLICK", "VIEW", "PAY"]

def random_timestamp_last_6_days():
    now = datetime.utcnow()
    past = now - timedelta(days=6)

    random_seconds = random.uniform(0, (now - past).total_seconds())
    return past + timedelta(seconds=random_seconds)

def generate_event():
    isinvalid = random.random() < 0.25 #chance de 25% do evento ser invalido

    customer_id = f"CUST_{random.randint(1, 5)}"
    event_type = random.choice(EVENT_TYPES)
    amount = round(random.uniform(10,500), 2)
    currency = "USD"

    invalid_field = None
    if isinvalid:
        invalid_field = random.choice([
            "customer_id", 
            "event_type", 
            "amount", 
            "currency"
        ])
    event = {
        "event_id": str(uuid.uuid4()),
        "customer_id": None if invalid_field == "customer_id" else customer_id,
        "event_type": random.choice(INVALID_EVENTE_TYPES) if invalid_field == "event_type" else event_type,
        "amount": round(random.uniform(-500,-10), 2) if invalid_field == "amount" else amount,
        "currency": None if invalid_field == "currency" else currency,
        "event_timestamp": random_timestamp_last_6_days().isoformat(),
        "is_valid": not isinvalid,
        "invalid_field": invalid_field
    } 

    return event["customer_id"], event

print("Começando a produzir eventos...")

while True:
    key, event = generate_event()

    Producer.send(
        topic = Topic_NAME,
        key = key,
        value = event
    )
    print(f"Evento produzido | key = {key} | valid ={event['is_valid']} | ts={event['event_timestamp']}")



    time.sleep(1)

    


