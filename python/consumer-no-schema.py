from dataclasses import dataclass
from typing import Any, Dict
from confluent_kafka import Producer, Consumer
import json

@dataclass
class Measurement:
   measurement: str
   unit: str
   value: float

def json_to_measurement(data: Dict[str, Any])->Measurement:
  return Measurement(measurement=data['measurement'],unit=data['unit'],value=data['value'])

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

def consume(topic: str, config: Dict[str, str]):
  # sets the consumer group ID and offset
  # Remove schema registry entries from config
  config.pop('url')
  config.pop('basic.auth.user.info')
  #config["group.id"] = "consumer-without-schema-5"
  config["auto.offset.reset"] = "earliest"

  # creates a new consumer instance
  consumer_config = { key: config[key] for key in ['bootstrap.servers', 'security.protocol', 'sasl.mechanisms', 'sasl.username', 'sasl.password', 'group.id']}
  consumer = Consumer(consumer_config)

  # subscribes to the specified topic
  consumer.subscribe([topic])

  try:
    while True:
      # consumer polls the topic and prints any incoming messages
      msg = consumer.poll(1.0)
      if msg is not None and msg.error() is None:
        value = msg.value().decode("utf-8")
        json_value = json.loads(value)
        measurement = json_to_measurement(json_value)
        #print(f"Consumed message from topic {topic}: key = {key:12} value = {value:12}")
        print (f'{measurement}')
  except KeyboardInterrupt:
    pass
  finally:
    # closes the consumer connection
    consumer.close()

def main():
  config = read_config()
  topic_suffix = "test-no-schema"
  #topic_suffix = "test-with-schema"
  topic = config.pop('topic.prefix').strip('"')+topic_suffix
  consume(topic, config)

main()
