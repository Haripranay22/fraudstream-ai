"""Reading transactions.raw with Spark, shared by the stream jobs (moved out of dedupe_check, #67)."""

from pyspark.sql import DataFrame, SparkSession

from streaming.schemas import TOPIC_RAW
from streaming.settings import KAFKA_BOOTSTRAP_SERVERS, MAX_OFFSETS_PER_TRIGGER


def read_raw_stream(spark: SparkSession) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", TOPIC_RAW)
            .option("startingOffsets", "earliest")   # first run only; after that the checkpoint decides
            .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
            .option("failOnDataLoss", "true")        # offsets gone (e.g. Kafka recreated) = stop, don't skip
            .load())


def read_raw_batch(spark: SparkSession) -> DataFrame:
    """The whole topic as it is now, as a batch."""
    return (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", TOPIC_RAW).option("startingOffsets", "earliest")
            .option("endingOffsets", "latest").load())
