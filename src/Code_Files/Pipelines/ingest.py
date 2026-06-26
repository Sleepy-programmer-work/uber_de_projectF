from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Event Hubs configuration
EH_NAMESPACE  = "uberevents97"
EH_NAME = "ubertopic"

EH_CONN_STR  = spark.conf.get("connection_string")

#copied from documentation
KAFKA_OPTIONS = {
  "kafka.bootstrap.servers"  : f"{EH_NAMESPACE}.servicebus.windows.net:9093",
  "subscribe"                : EH_NAME,
  "kafka.sasl.mechanism"     : "PLAIN",
  "kafka.security.protocol"  : "SASL_SSL",
  "kafka.sasl.jaas.config"   : f"kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$ConnectionString\" password=\"{EH_CONN_STR}\";",
  "kafka.request.timeout.ms" : 10000,
  "kafka.session.timeout.ms" : 10000,
  "maxOffsetsPerTrigger"     : 10000,
  "failOnDataLoss"           : 'true',
  "startingOffsets"          : 'earliest'
}

#@dp.table decorator is used to define a table that will be used in the pipeline. The function rides_raw() reads data from the Kafka source (Event Hubs) and returns a DataFrame with the raw data. The values are cast to string for further processing in the pipeline.
@dp.table
def rides_raw():
    df = spark.readStream.format("kafka")\
                .options(**KAFKA_OPTIONS)\
                .load()

    # Converting Values To string
    df = df.withColumn("rides",col("value").cast("string"))

    return df