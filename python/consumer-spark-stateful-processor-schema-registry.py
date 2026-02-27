# Use spark-submit for running this code, e.g. 
# spark-submit \
#  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
#  --conf 'spark.executor.extraJavaOptions=-Dlog4j.configuration=log4j/log4j.properties' \
#  --conf 'spark.driver.extraJavaOptions=-Dlog4j.configuration=log4j/log4j.properties' \
#  consumer-spark-filter-schema-id.py

# Note: This code requires Spark 4.x or Databricks Runtime 16.2 and above

from typing import Any, Dict, Tuple
import json
import jsonschema
import traceback
import requests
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

# Use a factory for parameterizing the SchemaRegistryQueryProcessor wherever it is instanciated by Spark
def getSchemaRegistryQueryProcessor(validateSchema: bool, schemaRegistryUrl: str, schemaRegistryUsername: str, schemaRegistryPassword: str, schemaTTLDurationMs: int=7*24*60*1000):
  class SchemaRegistryQueryProcessor(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        self.schema_id_map = handle.getMapState(stateName="schemas", userKeySchema="schema_id string", valueSchema="schema string", ttlDurationMs=schemaTTLDurationMs)
        self.validateSchema = validateSchema
        self.schemaRegistryUrl = schemaRegistryUrl
        self.schemaRegistryUsername = schemaRegistryUsername
        self.schemaRegistryPassword = schemaRegistryPassword
        self.schemaRegistryHeaders = { 
           'Accept': 'application/vnd.schemaregistry.v1+json',
        }

    def getSchemaFromRegistry(self, id: str):
      res = requests.get(url=f'{self.schemaRegistryUrl}/schemas/ids/{id}', 
        auth=(self.schemaRegistryUsername, self.schemaRegistryPassword),
        headers=self.schemaRegistryHeaders,
        params={'format': ''},
        data=None
      )
      if res != None and res.status_code == 200:
         return res.json().get('schema')
      return None

    def deserialize_json(self, data: str, schema)->Tuple[str, bool]:
      decoded_data = data.decode('UTF-8')
      valid = None
      if self.validateSchema:
        try:
          valid = True
          json_data = json.loads(decoded_data)
          jsonschema.validate(json_data, schema)
        except Exception as ex:
          valid = False
      return decoded_data, valid

    def deserialize(self, data_str: str, schema_str)->Tuple[str, bool]:
      schema = json.loads(schema_str)
      if '$schema' in schema:
        return self.deserialize_json(data_str, schema)
      return None, None

    def handleInputRows(self, key, rows, timerValues) -> T.Iterator[T.Row]:
      for row in rows:
        data = row.asDict()
        schemaId = str(data['schema_id'])
        schema_str=None
        if self.schema_id_map.exists():
          if self.schema_id_map.containsKey(schemaId):
            #print (f'Using cached schema for schema ID {schemaId}')
            schema_str = self.schema_id_map.getValue(schemaId)[0] # value is a tuple
        if schema_str is None:
          #print (f'Querying schema for schema ID {schemaId} from registry (again?)')
          schema_str = self.getSchemaFromRegistry(schemaId)
          self.schema_id_map.updateValue(schemaId, (str(schema_str),)) # Value is a tuple, see: https://docs.databricks.com/gcp/en/stateful-applications/
        value_binary = data['value']
        # We always return json even if the data was in avro or protobuf as this is supported by PyArrow (but no support for Variants at the moment)
        data['value_json_str'], data['value_valid'] = self.deserialize(value_binary, schema_str)
        row = T.Row(**data)
        yield row
  return SchemaRegistryQueryProcessor()

def consume(topic: str, config: Dict[str, str]):

  print (f'Starting to consume from topic {topic}')
  # Note: We need to use RocksDB as state store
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
    .option("kafka.sasl.jaas.config", f"org.apache.kafka.common.security.plain.PlainLoginModule required username=\"{config['sasl.username']}\" password=\"{config['sasl.password']}\";")
    .option("kafka.ssl.endpoint.identification.algorithm", "https")
    .option("startingOffsets", "earliest")
    .option("includeHeaders","true")
    .option("minPartitions",64)
    .load()
  )

  # This checks if a magic byte \x00 is present at the beginning of the value and extracts the schema ID into column "schema_id" if this is the case.
  # It then removes the five extra bytes just keeping the serialized value
  df = df \
    .withColumn("schema_id", F.when(F.ascii(F.col("value"))==0,
      F.conv(F.hex(F.substring(F.col("value"), 1, 5)), 16, 10).cast("int")
      ).otherwise(None)) \
    .withColumn("value", F.when(F.ascii(F.col("value"))==0, F.substring(F.col("value"), 6, F.character_length(F.col("value"))-5)).otherwise(F.col("value")))

  # We prepare two extra columns to be used by the stateful processor in the next step:
  # value_json_str: Will contain a json string with the deserialized data
  # value_valid: Will be True by default. If the processor is configured to check validity, it can be either True or False, depending on the result.
  df = df.withColumn('value_json_str', F.lit(None).cast(T.StringType())) \
    .withColumn('value_valid', F.lit(True))

  # The stateful processor will unpack the events if necessary and optionally validate against the json schema
  username, password = config.get('basic.auth.user.info').split(':')
  schemaRegistryQueryProcessor = getSchemaRegistryQueryProcessor(
     validateSchema=True,
     schemaRegistryUrl=config.get('url'),
     schemaRegistryUsername=username,
     schemaRegistryPassword=password,
     #schemaTTLDurationMs=1000 # Schemas are remembered for 1 second (for testing)
     schemaTTLDurationMs=7*24*60*1000 # Default: schemas are remembered for 1 week (=default retention time of topics)
     )
  df = df \
    .groupBy('partition') \
    .transformWithState(
    statefulProcessor=schemaRegistryQueryProcessor,
    outputStructType=df.schema,
    #outputMode="Update",
    outputMode="Append",
    timeMode="ProcessingTime",
  ) \
  .drop('value')


  # Create a variant from the json string. A variant type is used as the schema can evolve
  df = df.withColumn("value_variant", F.parse_json("value_json_str")) \
    .drop('value_json_str')

  # Example how to extract data from a variant
  df = df.select(
      "*",
      F.variant_get(F.col("value_variant"), "$.measurement", "string").alias("measurement"),
      F.variant_get(F.col("value_variant"), "$.unit", "string").alias("unit"),
      F.variant_get(F.col("value_variant"), "$.value", "double").alias("value")
  )

  query = df \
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
