# Use spark-submit for running this code, e.g. 
# spark-submit \
#  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
#  --conf 'spark.executor.extraJavaOptions=-Dlog4j.configuration=log4j/log4j.properties' \
#  --conf 'spark.driver.extraJavaOptions=-Dlog4j.configuration=log4j/log4j.properties' \
#  consumer-spark-no-schema.py

from typing import Dict
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode
from pyspark.sql.functions import split
from pyspark.sql.functions import decode, from_json
from pyspark.sql.types import *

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

  print (f'Starting to consume from topic {topic}')
  spark = SparkSession \
      .builder \
      .appName("ReadFromKafka") \
      .getOrCreate()
  spark.sparkContext.setLogLevel("WARN")

  df = (spark
    .readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", config['bootstrap.servers'])
    .option("subscribePattern", topic)
    .option("kafka.sasl.mechanism", config['sasl.mechanisms'])
    .option("kafka.security.protocol", config['security.protocol'])
    # Either the next line or the line after that are required
    #.option("kafka.sasl.jaas.config", f"kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username=\"{config['sasl.username']}\" password=\"{config['sasl.password']}\";")
    .option("kafka.sasl.jaas.config", f"org.apache.kafka.common.security.plain.PlainLoginModule required username=\"{config['sasl.username']}\" password=\"{config['sasl.password']}\";")
    .option("kafka.ssl.endpoint.identification.algorithm", "https")
    .option("startingOffsets", "earliest")
    .option("includeHeaders","true")
    .option("minPartitions",64)
    .load()
  )
  #schema = spark.read.json(df.rdd.map(lambda r: r['value'])).schema
  schema = StructType([
     StructField("measurement", StringType()),
     StructField("unit", StringType()),
     StructField("value", DoubleType())
     ])
  values = df \
    .withColumn("value_str", decode("value", "UTF-8")) \
    .drop("value") \
    .withColumn("value_json", from_json("value_str", schema)).select("*", "value_json.*") \
    .drop("value_str") \
    .drop("value_json")
  
  query = values \
    .writeStream \
    .format("console") \
    .start()

  query.awaitTermination()

def main():
  config = read_config()
  topic_suffix = "test-no-schema"
  topic = config.pop('topic.prefix').strip('"')+topic_suffix
  consume(topic, config)

main()
