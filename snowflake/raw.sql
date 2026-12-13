-- 3.02 raw landing tables + stage (#99, #100). Run by loader/kafka_to_snowflake.py on every start (idempotent).
-- One table per Kafka topic, each row = one Kafka message exactly as received. dbt parses + types it.
CREATE SCHEMA IF NOT EXISTS RAW;
CREATE FILE FORMAT IF NOT EXISTS RAW.KAFKA_JSONL TYPE = JSON COMPRESSION = GZIP;
CREATE STAGE IF NOT EXISTS RAW.KAFKA_STAGE FILE_FORMAT = RAW.KAFKA_JSONL
  COMMENT = 'Exported Kafka batches: <topic>/p<partition>_<first offset>_<last offset>.jsonl.gz';
{tables}
