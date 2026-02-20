# Use spark-submit for running this code, e.g. 
# spark-submit \
#  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
#  --conf 'spark.executor.extraJavaOptions=-Dlog4j.configuration=log4j/log4j.properties' \
#  --conf 'spark.driver.extraJavaOptions=-Dlog4j.configuration=log4j/log4j.properties' \
#  consumer-spark-filter-schema-id.py

# Note: This code requires Spark 4.x or Databricks Runtime 16.2 and above

from typing import Dict
import json
from pyspark.sql import SparkSession
from pyspark.sql.streaming.stateful_processor import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.functions import explode
from pyspark.sql.functions import split
import pyspark.sql.types as T
import pyspark.sql.functions as F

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

class SchemaRegistryQueryProcessor(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
      self.schema_id_map = handle.getMapState(stateName="schemas", userKeySchema="schema_id int", valueSchema="schema string")
      #self.schema_id_map[]

    def handleInputRows(self, key, rows, timerValues) -> T.Iterator[T.Row]:
      for row in rows:
        #schema_id = row['schema_id']
        schema = '{}'
        #if self.schema_id_map.exists():
        #  if self.schema_id_map.containsKey(schema_id):
        #    schema = self.schema_id_map.getValue(schema_id)
        #yield T.Row(**row.asDict(), value_map=schema)
        schema = T.StructType([
            T.StructField("measurement", T.StringType()),
            T.StructField("unit", T.StringType()),
            T.StructField("value", T.DoubleType())
            ])
        values = row.asDict()
        #values['value_map'] = json.loads(values['value'])
           #row.withColumn(F.col('values_map'), F.from_json(F.decode(F.col['value'], "UTF-8"), schema))
        #values['value_map'] = F.from_json(F.decode(values['value'], "UTF-8"), schema)
        yield T.Row(**values)

def consume(topic: str, config: Dict[str, str]):

  print (f'Starting to consume from topic {topic}')
  spark = SparkSession \
      .builder \
      .appName("ReadFromKafka") \
      .config("spark.sql.streaming.stateStore.providerClass", "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider") \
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
#  schema = T.StructType([
#     T.StructField("measurement", T.StringType()),
#     T.StructField("unit", T.StringType()),
#     T.StructField("value", T.DoubleType())
#     ])
  # We assume that there might be a magic byte and 4 bytes with a schema ID at the beginning of the value.
  # Lambda + UDF for extracting the i-th byte of the binary string as an integer
  #byte_extractor_udf_func = lambda i: lambda a: a[i]
  #byte_extractor_udf = lambda i: udf(byte_extractor_udf_func(i), returnType=T.IntegerType())
  # Lambda + UDF for cutting the first n byte of the provided binary string and return the rest of the string
  #cut_first_bytes_udf_func = lambda i: lambda a: a[i:]
  #cut_first_bytes_udf = lambda i: udf(cut_first_bytes_udf_func(i), returnType=T.BinaryType())

  # This checks if a magic byte \x00 is present at the beginning of the value and extracts the schema ID into column "schema_id" if this is the case.
  # It then removes the five extra bytes just keeping the serialized value
  df = df \
    .withColumn("schema_id", F.when(F.ascii(F.col("value"))==0,
      F.conv(F.hex(F.substring(F.col("value"), 1, 5)), 16, 10).cast("int")
      ).otherwise(None)) \
    .withColumn("value", F.when(F.ascii(F.col("value"))==0, F.substring(F.col("value"), 6, F.character_length(F.col("value"))-5)).otherwise(F.col("value")))

  kafka_input_schema = df.schema
  kafka_schema_with_value_map = kafka_input_schema.add(T.StructField("value_map", T.MapType(T.StringType(), T.StringType()), False))
  print (kafka_schema_with_value_map)
#  values = df \
#    .withColumn("value_str", F.from_json(F.decode("value", "UTF-8"), schema)) \
#    .drop("value") \
#    .select("*", "value_str.*") \
#    .drop("value_str")
  df = df.withColumn('value_map', F.create_map().cast(T.MapType(T.StringType(), T.StringType())))
  values = df \
    .groupBy('partition') \
    .transformWithState(
    statefulProcessor=SchemaRegistryQueryProcessor(),
    outputStructType=kafka_schema_with_value_map,
    outputMode="Update",
    timeMode="None",
  )

  query = values \
    .writeStream \
    .format("console") \
    .start()

  query.awaitTermination()

def main():
  config = read_config()
  topic_suffix = "test-with-schema"
  #topic_suffix = "test-no-schema"
  topic = config.pop('topic.prefix').strip('"')+topic_suffix
  consume(topic, config)

main()
