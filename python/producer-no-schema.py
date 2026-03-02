from dataclasses import asdict, dataclass
import random
import json
from typing import Dict
from confluent_kafka import Producer, Consumer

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

def produce(topic: str, config: Dict[str, str]):
  # creates a new producer instance
  # Remove schema registry entries from config
  config.pop('url')
  config.pop('basic.auth.user.info')
  producer_config = { key: config[key] for key in ['bootstrap.servers', 'security.protocol', 'sasl.mechanisms', 'sasl.username', 'sasl.password']}
  producer = Producer(producer_config)

  # produces a few sample messages
  for i in range(5):
    key = None
    temperature = round (random.random() * 50 - 20, 2)
    value = Measurement('temperature' , '°C', temperature)
    value_json = json.dumps(measurement_to_dict(value))
    producer.produce(topic, key=key, value=value_json)
    print(f"Produced message to topic {topic}: value = {value_json}")

  # send any outstanding or buffered messages to the Kafka broker
  producer.flush()

def main():
  config = read_config()
  topic_suffix = "test-no-schema"
  topic = config.pop('topic.prefix').strip('"')+topic_suffix
  produce(topic, config)

main()
