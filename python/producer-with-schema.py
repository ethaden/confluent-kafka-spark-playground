from dataclasses import dataclass, asdict
import random
import json
from typing import Any, Dict
from confluent_kafka import Producer, Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

@dataclass
class Measurement:
   measurement: str
   unit: str
   value: float

def measurement_to_dict(measurement: Measurement, ctx=None):
   return asdict(measurement)

def read_config()->Dict[str, str]:
    # reads the client configuration from client.properties
    # and returns it as a key-value map
    config = {}
    with open("client.properties") as fh:
        for line in fh:
            line = line.strip()
            if len(line) != 0 and line[0] != "#":
                parameter, value = line.strip().split('=', 1)
                config[parameter] = value.strip()
    return config

def get_schema()->Dict[str, Any]:
   return '''
  {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "Measurement",
    "description": "A measurement with physical unit",
    "type": "object",
    "properties": {
      "measurement": {
        "description": "Name of the measurement",
        "type": "string"
      },
      "unit": {
        "description": "Physical unit of the measurement",
        "type": "string"
      },
      "value": {
        "description": "Name of the measurement",
        "type": "number"
      }
    },
    "required": [ "measurement", "unit", "value" ]
  }
  '''

def produce(topic: str, config: Dict[str, str]):
  schema_str = get_schema()

  schema_registry_conf = {
     'url': config.pop('url'),
     'basic.auth.user.info': config.pop('basic.auth.user.info')
  }
  schema_registry_client = SchemaRegistryClient(schema_registry_conf)
  serializer_configs = {
      'auto.register.schemas': True, # DO NOT SET TO TRUE IN PRODUCTION, USE CI/CD INSTEAD
      #'use.latest.version': True
  }

  json_serializer = JSONSerializer(schema_str, schema_registry_client, measurement_to_dict, serializer_configs)

  # creates a new producer instance
  producer_config = { key: config[key] for key in ['bootstrap.servers', 'security.protocol', 'sasl.mechanisms', 'sasl.username', 'sasl.password']}
  producer = Producer(producer_config)

  # produces a few sample messages
  for i in range(5):
    key = None
    temperature = round (random.random() * 50 - 20, 2)
    value = Measurement('temperature' , '°C', temperature)
    value_json = json_serializer(value, SerializationContext(topic, MessageField.VALUE))
    print (value_json)
    producer.produce(topic, key=key, value=value_json)
    print(f"Produced message to topic {topic}: value = {value}")

  # send any outstanding or buffered messages to the Kafka broker
  producer.flush()


def main():
  config = read_config()
  topic_suffix = "test-with-schema"
  topic = config.pop('topic.prefix').strip('"')+topic_suffix

  produce(topic, config)

main()
