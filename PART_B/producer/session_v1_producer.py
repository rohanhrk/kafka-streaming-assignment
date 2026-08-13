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
SESSION_STOP_TOPIC = "session_stop"
# ---------------------------------------------------------
# Constants
# ---------------------------------------------------------

SESSION_COUNT = 300
UNMATCHED_STOP_PROBABILITY = 0.08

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

STOP_REASONS = [
    "COMPLETED",
    "USER_STOPPED",
    "FAULT"   
]

# # ---------------------------------------------------------
# # SCHEMA REGISTRY
# # ---------------------------------------------------------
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
    
    stop_serializer = AvroSerializer(
        schema_registry_client = schema_registry,
        schema_str = None, #  means the key schema is obtained only from Schema Registry
        conf = {
            "auto.register.schemas": False,
            "use.latest.version": True,
            "subject.name.strategy": topic_subject_name_strategy 
        }                                 
    )
    
    return start_serializer, stop_serializer

# ---------------------------------------------------------
# Kafka Producer
# ---------------------------------------------------------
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

def generate_session_start(session_id):
    station_id = generate_station_id()
    connector_id = generate_connector_id()
    vehicle_id = generate_vehicle_id()
    user_id = generate_user_id()
    start_time = generate_start_time()
    start_soc_pct = generate_start_soc_pct()
    
    session_start = {
        "session_id": session_id,
        "station_id": station_id,
        "connector_id": connector_id,
        "vehicle_id": vehicle_id,
        "user_id": user_id,
        "start_time" : start_time,
        "start_soc_pct": start_soc_pct
    }
    
    return session_start

def generate_session_stop(session_start):
    duration_minutes = random.randint(10, 90)
    stop_time = (
        session_start["start_time"] +
        duration_minutes * 60 * 1000
    )
    end_soc_pct = random.randint(
        session_start["start_soc_pct"] + 1,
        95
    )
    energy_kwh = round(
        random.uniform(5.0, 60.0),
        2
    )
    
    session_stop = {
        "session_id" : session_start["session_id"],
        "station_id" : session_start["station_id"],
        "stop_time" : stop_time,
        "end_soc_pct" : end_soc_pct,
        "energy_kwh" : energy_kwh,
        "stop_reason" : random.choice(STOP_REASONS)
    }
    
    return session_stop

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
    
def generate_session(producer, string_serializer, start_avro_serializer, stop_avro_serializer, session_number):
    session_id = generate_session_id(session_number)
    session_start = generate_session_start(session_id)
    produce_event(
        producer=producer,
        topic=SESSION_START_TOPIC,
        key=session_id,
        value=session_start,
        string_serializer = string_serializer,
        avro_serializer = start_avro_serializer
    )    
    
    # decide whether STOP should be generated
    has_stop = random.random() > UNMATCHED_STOP_PROBABILITY
    
    if not has_stop:
        print(
            f"Unmatched start generated: "
            f"{session_id}"
        )
        return
    
    session_stop = generate_session_stop(session_start)
    produce_event(
        producer=producer,
        topic=SESSION_STOP_TOPIC,
        key=session_id,
        value=session_stop,
        string_serializer = string_serializer,
        avro_serializer=stop_avro_serializer
    )
# ---------------------------------------------------------
# Main
# ---------------------------------------------------------

def main():
    print("Starting session V1 producer...")
    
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
    start_avro_serializer, stop_avro_serializer = create_avro_serializers(schema_registry)
    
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
            start_avro_serializer=start_avro_serializer,
            stop_avro_serializer=stop_avro_serializer,
            session_number=session_number
        )
        
        # Give Kafka a chance to process delivery callbacks.
        producer.poll(0)
        
        time.sleep(0.5)
    
    # ---------------------------------------------
    # Wait for all messages to be delivered
    # ---------------------------------------------
    producer.flush()
    
    print(f"\nGenerated {SESSION_COUNT} sessions.")
    print(f"Session v1 producer completed")
    
if __name__ == "__main__":
    main()