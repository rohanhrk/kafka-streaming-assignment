import json
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.serialization import (
    SerializationContext,
    MessageField,
    StringSerializer
)
from confluent_kafka.schema_registry import SchemaRegistryClient, topic_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroSerializer

from config import (
    KAFKA_CONFIG,
    SCHEMA_REGISTRY_CONFIG
)

SESSION_START_TOPIC = "session_start"

# ---------------------------------------------------------
# Constants
# ---------------------------------------------------------

SESSION_COUNT = 300

STATIONS = [
    "ST-DEL-001",
    "ST-DEL-002",
    "ST-MUM-003",
    "ST-MUM-004",
    "ST-BEN-005",
    "ST-BEN-006",
    "ST-HYD-007",
    "ST-HYD-008",
    "ST-PUN-009",
    "ST-PUN-010",
]

PAYMENT_METHOD = [
    "APP_WALLET",
    "CREDIT_CARD",
    "RFID_CARD"
]

# ---------------------------------------------------------
# PATH
# ---------------------------------------------------------
def create_schema_registry_client():
    # Create and return a Schema Registry client.
    return SchemaRegistryClient(SCHEMA_REGISTRY_CONFIG)


# ---------------------------------------------------------
# Serializer
# ---------------------------------------------------------
def create_string_serializer():
    return StringSerializer("utf_8")

def create_avro_serializers(schema_registry):
    start_serializer = AvroSerializer(
        schema_registry_client = schema_registry,
        schema_str = None, #  means the key schema is obtained only from Schema Registry
        conf = {
            "auto.register.schemas": False,
            "use.latest.version": True,
            "subject.name.strategy": topic_subject_name_strategy 
        }
    )
    
    return start_serializer

def create_producer():
    return Producer(KAFKA_CONFIG)

# ---------------------------------------------------------
# Session Data Generation
# ---------------------------------------------------------
def generate_session_id(session_number):
    return f"SESS-{session_number:06d}"

def generate_station_id():
    return random.choice(STATIONS)

def generate_connector_id():
    return random.randint(2, 4)

def generate_vehicle_id():
    return f"EV-{random.randint(10000, 99999)}"

def generate_user_id():
    return f"USR-{random.randint(1000, 9999)}"

def generate_start_time():
    return datetime.now(timezone.utc).timestamp() * 1000

def generate_start_soc_pct():
    return random.randint(5, 60)

def generate_payment_method():
    return random.choice(PAYMENT_METHOD)

def generate_session_start(session_id):
    station_id = generate_station_id()
    connector_id = generate_connector_id()
    vehicle_id = generate_vehicle_id()
    user_id = generate_user_id()
    start_time = generate_start_time()
    start_soc_pct = generate_start_soc_pct()
    payment_method = generate_payment_method()
    
    session_start = {
        "session_id": session_id,
        "station_id": station_id,
        "connector_id": connector_id,
        "vehicle_id": vehicle_id,
        "user_id": user_id,
        "start_time" : start_time,
        "start_soc_pct": start_soc_pct,
        "payment_method": payment_method
    }
    
    return session_start

# ---------------------------------------------------------
# Delivery Report
# ---------------------------------------------------------
def delivery_report(err, mssg):
    try:
        print(
            f"Delivered | "
            f"topic={mssg.topic()} | "
            f"key={mssg.key()} | "
            f"partition={mssg.partition()} | "
            f"offset={mssg.offset()}"
        )
    except:
        print(f"Delivery failed: {err}")

# ---------------------------------------------------------
# Session Data Produce to Kafka Topic
# ---------------------------------------------------------
def produce_event(producer, topic, key, value, string_serializer, avro_serializer):
    producer.produce(
        topic = topic,
        key = string_serializer(key),
        value = avro_serializer(
            value,
            SerializationContext(
                topic,
                MessageField.VALUE
            )
        ),
        on_delivery = delivery_report
    )
    
    # Give Kafka a chance to process delivery callbacks.
    producer.poll(0)
    
def generate_session(producer, string_serializer, start_serializer, session_number):
    session_id = generate_session_id(session_number)
    session_start = generate_session_start(session_id)
    produce_event(
        producer=producer,
        topic=SESSION_START_TOPIC,
        key=session_id,
        value=session_start,
        string_serializer = string_serializer,
        avro_serializer = start_serializer
    )    
    
# ---------------------------------------------------------
# Main
# ---------------------------------------------------------

def main():
    print("Starting session_v2 producer...")
    
    # ---------------------------------------------
    # Create Schema Registry client
    # ---------------------------------------------
    schema_registry = create_schema_registry_client()
    
    # ---------------------------------------------
    # String Serializer - KEY
    # ---------------------------------------------
    string_serializer = create_string_serializer()
    
    # ---------------------------------------------
    # Create Avro serializers - Value
    # ---------------------------------------------
    start_serializer = create_avro_serializers(schema_registry)
    
    # ---------------------------------------------
    # Create Kafka producer
    # ---------------------------------------------
    producer = create_producer()
    
    # ---------------------------------------------
    # Generate sessions
    # ---------------------------------------------
    for session_number in range(1, SESSION_COUNT + 1):
        generate_session(
            producer=producer,
            string_serializer=string_serializer,
            start_serializer=start_serializer,
            session_number=session_number
        )
        
        time.sleep(1)
    
    # ---------------------------------------------
    # Wait for all messages to be delivered
    # ---------------------------------------------
    producer.flush()
    
    print(f"\nGenerated {SESSION_COUNT} sessions.")
    print(f"Session V2 producer completed")
    
if __name__ == "__main__":
    main()