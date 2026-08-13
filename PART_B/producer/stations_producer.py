import json
import random
import time
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.serialization import (
    SerializationContext,
    MessageField,
    StringSerializer
)
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from faker import Faker

from config import (
    KAFKA_CONFIG,
    SCHEMA_REGISTRY_CONFIG
)

STATIONS_TOPIC = "charging_stations"

# ---------------------------------------------------------
# Constants
# ---------------------------------------------------------
STATIONS_PER_CITY = {
    "Delhi": 3,
    "Mumbai": 3,
    "Bengaluru": 2,
    "Hyderabad": 2,
    "Pune": 2,
}

POWER_OPTIONS = [
    50.0, 
    150.0, 
    350.0
]

STATUSES = [
    "ACTIVE", 
    "MAINTENANCE"
]

fake = Faker("en_IN")
WAIT_BETWEEN_EVENTS_SECONDS = 1

# ---------------------------------------------------------
# Schema Path
# ---------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent.parent
SCHEMA_PATH = (
    BASE_DIR
    / "schemas"
    / "charging_stations.avsc"
)

# ---------------------------------------------------------
# Schema Registry
# ---------------------------------------------------------
def load_schema():
    
    with open(
        SCHEMA_PATH,
        "r",
        encoding="utf-8"
    ) as file:
        return file.read()

def create_schema_registry_client():
    schema_registry = SchemaRegistryClient(
        SCHEMA_REGISTRY_CONFIG
    )
    return schema_registry

# ---------------------------------------------------------
# Serializer
# ---------------------------------------------------------
def create_string_serializer(): 
    return StringSerializer("utf_8")

def create_avro_serializer(schema_registry):
    schema = load_schema()
    avro_serializer = AvroSerializer(
        schema_registry,
        schema
    )
    return avro_serializer

# ---------------------------------------------------------
# Kafka Producer
# ---------------------------------------------------------
def create_producer():
    producer = Producer(KAFKA_CONFIG)
    return producer

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
        return
    
    print(
        f"Delivered station={msg.key()} "
        f"partition={msg.partition() }"
        f"offset={msg.offset()}"
    )
    
# ---------------------------------------------------------
# Station Data Generation
# ---------------------------------------------------------
def generate_station_id(city, station_number):
    return f"ST-{city[0:3].upper()}-{station_number:03d}"

def generate_station_name():
    return f"{fake.street_name()} EV Station"

def generate_latitude():
    return fake.latitude()

def generate_longitude():
    return fake.longitude()

def generate_max_power_kw():
    return random.choice(POWER_OPTIONS)

def generate_num_connectors():
    return random.randint(4, 6)

def generate_tariff_per_kwh():
    return round(random.uniform(12, 22), 2)

def generate_status():
    return random.choice(STATUSES)

def generate_station(city, station_number):
    station_id = generate_station_id(city, station_number)
    station_name = generate_station_name()
    operator = "VoltRoute"
    latitude = generate_latitude()
    longitude = generate_longitude()
    max_power_kw = generate_max_power_kw()
    num_connectors = generate_num_connectors()
    tariff_per_kwh = generate_tariff_per_kwh()
    status = generate_status()
    
    station = {
        "station_id" : station_id,
        "station_name" : station_name,
        "city" : city,
        "operator" : operator,
        "latitude" : latitude,
        "longitude" : longitude,
        "max_power_kw" : max_power_kw,
        "num_connectors" : num_connectors,
        "tariff_per_kwh" : tariff_per_kwh,
        "status" : status
    }
    
    return station

# ---------------------------------------------------------
# Delivery Callback
# ---------------------------------------------------------
def delivery_report(err, message):
    """
        Handle Kafka message delivery result.
    """
    try:
        f"Delivered "
        f"station={message.key().decode('utf-8')} "
        f"partition={message.partition()} "
        f"offset={message.offset()}"
    except:
        print(f"Delivery failed: {err}")
        

# ---------------------------------------------------------
# Key Serializer
# ---------------------------------------------------------
def generate_key_serializer(key, string_serializer):
    key_serialized = string_serializer(key)
    return key_serialized

# ---------------------------------------------------------
# Value Serializer
# ---------------------------------------------------------
def generate_value_serializer(station, avro_serializer):
    value_serialized = avro_serializer(
        station,
        SerializationContext(
            STATIONS_TOPIC,
            MessageField.VALUE
        )
    )
    return value_serialized

# ---------------------------------------------------------
# Produce Station
# ---------------------------------------------------------
def produce_station(
    producer, 
    string_serializer,
    avro_serializer, 
    station
): 
    """
        Serialize and publish one station
        to Kafka.
    """
    
    station_id = station["station_id"]
    
    producer.produce(
        topic=STATIONS_TOPIC,
        key=generate_key_serializer(station_id, string_serializer),
        value=generate_value_serializer(station, avro_serializer),
        on_delivery=delivery_report
    )
    
    # Trigger delivery callbacks
    producer.poll(0)
    
    print(
        f"Published to {STATIONS_TOPIC} "
        f"station_id={station_id}"
    )

    
    
# ---------------------------------------------------------
# Produce All Stations
# ---------------------------------------------------------
def produce_stations(
    producer,
    string_serializer,
    avro_serializer
):
    """
    Generate and publish stations
    for all configured cities.
    """
    
    station_number = 1
    station_count = 0
    
    for city, stations_in_city in STATIONS_PER_CITY.items():
        for _ in range(stations_in_city):
            station = generate_station(
                city,
                station_number
            )
            
            produce_station(
                producer,
                string_serializer,
                avro_serializer,
                station
            )
            
            station_number += 1
            station_count += 1
            
            time.sleep(WAIT_BETWEEN_EVENTS_SECONDS)
    
    return station_count

# ---------------------------------------------------------
# Main
# ---------------------------------------------------------
def main():
    print(
        "Starting stations producer..."
    )

    print(
        "Press Ctrl+C to stop.\n"
    )
    
    # ---------------------------------------------
    # Schema Registry
    # ---------------------------------------------
    schema_registry = create_schema_registry_client()
    
    # ---------------------------------------------
    # String Serializer - KEY
    # ---------------------------------------------
    string_serializer = create_string_serializer()
    
    # ---------------------------------------------
    # Avro Serializer - VALUE
    # ---------------------------------------------
    avro_serializer = create_avro_serializer(schema_registry)
    
    # ---------------------------------------------
    # Kafka Producer
    # ---------------------------------------------
    producer = create_producer()
    
    station_count = 0
    
    try: 
        station_count = produce_stations(
           producer = producer,
           string_serializer = string_serializer,
           avro_serializer = avro_serializer
        )
    except KeyboardInterrupt:
        print("\nProducer stopped by user.")
    
    finally:
        producer.flush()
        print(
            f"\nTotal stations produced: "
            f"{station_count}"
        )

if __name__ == "__main__":
    main()