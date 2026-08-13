from pathlib import Path
from configparser import ConfigParser

BASE_DIR = Path(__file__).resolve().parent
CONFIG_DIR = BASE_DIR/"config"

def load_properties(filename):
    config = ConfigParser()
    
    with open(CONFIG_DIR/filename,'r') as file:
        properties = {}
        
        for line in file:
            line = line.strip()
            
            if not line or line.startswith("#"):
                continue
            
            key,value = line.split("=", 1)
            properties[key.strip()] = value.strip()
            
        return properties
    

KAFKA_CONFIG = load_properties(
    "kafka_config.properties"
)

SCHEMA_REGISTRY_CONFIG = load_properties(
    "schema_registry_config.properties"
)


STATIONS_TOPIC = "charging_stations"
SESSION_START_TOPIC = "session_start"
SESSION_STOP_TOPIC = "session_stop"
