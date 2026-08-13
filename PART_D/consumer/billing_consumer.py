import logging
import json
from datetime import datetime, timezone
from pathlib import Path
import time
import os

from confluent_kafka import Consumer, KafkaError, KafkaException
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
    SCHEMA_REGISTRY_CONFIG
)

SESSION_START_TOPIC = "session_start"
GROUP_ID = "billing-consumer-group"

CONSUMER_INSTANCE_ID = os.getenv(
    "CONSUMER_INSTANCE_ID",
    "consumer-1"
)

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
    consumer_config = {
        **KAFKA_CONFIG,
        "group.id": GROUP_ID,
        "client.id": CONSUMER_INSTANCE_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        
        # # Consumer Liveness
        # "session.timeout.ms": 45000,
        # "heartbeat.interval.ms": 15000,
        # "max.poll.interval.ms": 300000,
        
        # # Cooperative rebalancing
        # "partition.assignment.strategy": "cooperative-sticky",
    } 
    
    consumer = Consumer(consumer_config)
    return consumer

def on_assign(consumer, partitions):

    partition_numbers = [
        p.partition
        for p in partitions
    ]

    LOGGER.info(
        "[%s] Partitions Assigned: %s",
        CONSUMER_INSTANCE_ID,
        partition_numbers
    )

    consumer.assign(partitions)

def on_revoke(consumer, partitions):

    partition_numbers = [
        p.partition
        for p in partitions
    ]

    LOGGER.info(
        "[%s] Partitions Revoked: %s",
        CONSUMER_INSTANCE_ID,
        partition_numbers
    )

    # consumer.incremental_unassign(partitions)
def on_lost(consumer, partitions):

    partition_numbers = [   
        p.partition
        for p in partitions
    ]

    LOGGER.warning(
        "[%s] Partitions Lost: %s",
        CONSUMER_INSTANCE_ID,
        partition_numbers
    )
# ---------------------------------------------------------
# Message Processing
# ---------------------------------------------------------

def process_message(message, string_deserializer, avro_deserializer):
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
        "[%s] Processed message | key=%s | partition=%s | offset=%s | topic=%s | value=%s",
        CONSUMER_INSTANCE_ID,
        session_key,
        message.partition(),
        message.offset(),
        message.topic(),
        session_value
    )
    
def main():
    LOGGER.info(
        "Starting consumer: %s",
        CONSUMER_INSTANCE_ID
    )
    
    LOGGER.info(
        "Group ID: %s",
        GROUP_ID
    )
   
    schema_registry = create_schema_registry_client()
    
    string_deserializer = create_string_deserializer()
    
    avro_deserializer = create_avro_deserializer(schema_registry)

    consumer = create_consumer()
    
    consumer.subscribe(
        [SESSION_START_TOPIC],
        on_assign=on_assign,
        on_revoke=on_revoke,
        on_lost=on_lost
    )
    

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
            # 1. Process message first
            # -------------------------------------
            
            process_message(
                message,
                string_deserializer,
                avro_deserializer
            )
            
            # -------------------------------------
            # 2. Commit only after successfull processing
            # -------------------------------------
            try:
                consumer.commit(
                    message = message,
                    asynchronous=False
                )
                
                LOGGER.info(
                    "[%s] Offset Commited | partition=%s | offset=%s",
                    CONSUMER_INSTANCE_ID,
                    message.partition(),
                    message.offset()
                )
                time.sleep(3)

            except KafkaException as error:
                if error.args and error.args[0].code() == KafkaError.ILLEGAL_GENERATION:
                    LOGGER.warning(
                        "[%s] Commit skipped because consumer group is rebalancing.",
                        CONSUMER_INSTANCE_ID
                    )
                else:
                    LOGGER.error(
                        "[%s] Commit failed: %s",
                        CONSUMER_INSTANCE_ID,
                        error
                    )
        
    except KeyboardInterrupt:
        LOGGER.info(
            "[%s] Consumer stopped.",
            CONSUMER_INSTANCE_ID
        )
        
    finally:
        consumer.close()
        
        LOGGER.info(
            "[%s] Consumer closed.",
            CONSUMER_INSTANCE_ID
        )
       

# ---------------------------------------------------------
# Entry Point
# ---------------------------------------------------------
if __name__ == "__main__":
    main()