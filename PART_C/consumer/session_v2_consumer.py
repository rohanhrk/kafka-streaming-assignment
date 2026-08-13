import logging
import json
from datetime import datetime, timezone
from pathlib import Path
import time

from confluent_kafka import Consumer, KafkaException
from confluent_kafka.serialization import (
    SerializationContext,
    MessageField,
    StringDeserializer
)
from confluent_kafka.schema_registry import SchemaRegistryClient, topic_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroDeserializer
# ==========================================================
# Logger
# ==========================================================
# Configure application logging.
#
# Example:
#
# 2026-07-29 14:20:55 INFO Consumer Started

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

# Create one logger for this Python module.
LOGGER = logging.getLogger(__name__)

# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------
from config import (
    KAFKA_CONFIG,
    SCHEMA_REGISTRY_CONFIG,
    
)

SESSION_START_TOPIC = "session_start"
GROUP_ID = "session-v2-consumer"

# ---------------------------------------------------------
# Schema Registry
# ---------------------------------------------------------
def create_schema_registry_client():
    # Create and return a Schema Registry client.
    return SchemaRegistryClient(SCHEMA_REGISTRY_CONFIG)

# ---------------------------------------------------------
# Deserializer
# ---------------------------------------------------------
def create_string_deserializer():
    return StringDeserializer("utf_8")

def create_avro_deserializer(schema_registry):
    avro_deserializer = AvroDeserializer(
        schema_registry_client = schema_registry,
        schema_str = None, #  means the key schema is obtained only from Schema Registry
        conf = {
            "use.latest.version": True,
            "subject.name.strategy": topic_subject_name_strategy
        }
    )
    
    return avro_deserializer
    
# ---------------------------------------------------------
# Consumer
# ---------------------------------------------------------

def create_consumer():
    """
        Create Kafka consumer.
    """   
    consumer_config = {
        **KAFKA_CONFIG,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    } 
    
    consumer = Consumer(consumer_config)
    return consumer

# ---------------------------------------------------------
# Message Processing
# ---------------------------------------------------------

def process_message(message, string_deserializer, avro_deserializer):
    """
        Deserialize and display a Kafka message.
    """
    # ---------------------------------------------
    # Get Kafka key
    # ---------------------------------------------
    session_key = string_deserializer(
        message.key(),
        
        SerializationContext(
            message.topic(),
            MessageField.KEY
        )
    )
        
    session_value = avro_deserializer(
        message.value(),
        
        SerializationContext(
            message.topic(),
            MessageField.VALUE
        )
    )
    
    # ---------------------------------------------
    # Display message
    # ---------------------------------------------
    LOGGER.info(
        "Processed session_id=%s partition=%s offset=%s in topic=%s",
        session_key,
        message.partition(),
        message.offset(),
        SESSION_START_TOPIC
    )
    print(
        json.dumps(
            {"key": session_key, "value": session_value},
            indent=2,
            default=str
        )
    )
    
def main():
    print("Starting V2 consumer...")
    
    # ---------------------------------------------
    # Create Schema Registry client
    # ---------------------------------------------
    schema_registry = create_schema_registry_client()

    # ---------------------------------------------
    # Create String Deserializer - key
    # ---------------------------------------------
    string_deserializer = create_string_deserializer()
    
    # ---------------------------------------------
    # Create Avro deserializers - Value
    # ---------------------------------------------
    avro_deserializer = create_avro_deserializer(schema_registry)
    
    # ---------------------------------------------
    # Create Kafka consumer
    # ---------------------------------------------
    consumer = create_consumer()
    
    # ---------------------------------------------
    # consumer subscribe to respective kafka topic
    # ---------------------------------------------
    consumer.subscribe([SESSION_START_TOPIC])
    
    try:
        while True:
            
            message = consumer.poll(1.0)
            
            if message is None:
                continue
            
            if message.error():
                raise KafkaException(
                    message.error()
                )
            
            # -------------------------------------
            # Process message
            # -------------------------------------
            
            process_message(
                message,
                string_deserializer,
                avro_deserializer
            )
            
            # -------------------------------------
            # Commit offset
            # -------------------------------------
            consumer.commit(
                message = message,
                asynchronous=False
            )
            
            print("Offset committed.")
            time.sleep(1)
             
    except KeyboardInterrupt:
        print("\nStopping v2 consumer...")
        
    finally:
        consumer.close()
        
        print("Consumer closed.")
       

# ---------------------------------------------------------
# Entry Point
# ---------------------------------------------------------
if __name__ == "__main__":
    main()