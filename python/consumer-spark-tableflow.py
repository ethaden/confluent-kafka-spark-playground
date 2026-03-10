# Use spark-submit for running this code, e.g. 
# spark-submit \
#  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
#  --conf 'spark.executor.extraJavaOptions=-Dlog4j.configuration=log4j/log4j.properties' \
#  --conf 'spark.driver.extraJavaOptions=-Dlog4j.configuration=log4j/log4j.properties' \
#  consumer-spark-no-schema.py

from typing import Dict
from pyspark.sql import SparkSession
from pyspark import SparkConf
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
  conf = (SparkConf() \
      .setAppName("ReadFromTableflow") \
      .set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
      .set("spark.sql.catalog.tableflowdemo", "org.apache.iceberg.spark.SparkCatalog") \
      .set("spark.sql.catalog.tableflowdemo.type", "rest") \
      .set("spark.sql.catalog.tableflowdemo.uri", f"{config['tableflow.rest.catalog.endpoint']}") \
      .set("spark.sql.catalog.tableflowdemo.credential", f"{config['tableflow.api.key']}:{config['tableflow.api.secret']}") \
      .set("spark.sql.catalog.tableflowdemo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
      .set("spark.sql.catalog.tableflowdemo.rest-metrics-reporting-enabled", "false") \
      .set("spark.sql.defaultCatalog", "tableflowdemo") \
      .set("spark.sql.catalog.tableflowdemo.s3.remote-signing-enabled", "true")
  )
  spark = SparkSession.builder.config(conf=conf).getOrCreate()

  spark.sparkContext.setLogLevel("WARN")

  kafka_cluster_id = config['kafka.cluster.id']

  spark.sql(f"""
    SHOW TABLES in `{kafka_cluster_id}`
  """).show()

  spark.sql(f"""
    SELECT * from `{kafka_cluster_id}`.`{topic}`
  """).show()

def main():
  config = read_config()
  topic_suffix = "test-with-schema"
  topic = config.pop('topic.prefix').strip('"')+topic_suffix
  consume(topic, config)

main()
