-- 3.02 raw landing tables + stage (#99, #100). Run by loader/kafka_to_snowflake.py on every start (idempotent).
-- One table per Kafka topic, each row = one Kafka message exactly as received. dbt parses + types it.
CREATE SCHEMA IF NOT EXISTS RAW;
CREATE FILE FORMAT IF NOT EXISTS RAW.KAFKA_JSONL TYPE = JSON COMPRESSION = GZIP;
CREATE STAGE IF NOT EXISTS RAW.KAFKA_STAGE FILE_FORMAT = RAW.KAFKA_JSONL
  COMMENT = 'Exported Kafka batches: <topic>/p<partition>_<first offset>_<last offset>.jsonl.gz';
{tables}

-- Not from Kafka (Stage 5): written by ml/score_batch.py and by the alert desk.
CREATE TABLE IF NOT EXISTS RAW.MODEL_SCORES (
  TXN_ID STRING, MODEL_SCORE FLOAT, MODEL_VERSION STRING, SCORED_AT TIMESTAMP_NTZ
);
CREATE TABLE IF NOT EXISTS RAW.ANALYST_DISPOSITIONS (
  ALERT_ID STRING, DISPOSITION STRING, NOTE STRING, ANALYST STRING, DECIDED_AT TIMESTAMP_NTZ
);
-- Set by the API (#126), empty for alert desk clicks. ALTER, so tables created before the API get it too.
ALTER TABLE RAW.ANALYST_DISPOSITIONS ADD COLUMN IF NOT EXISTS IDEMPOTENCY_KEY STRING;
