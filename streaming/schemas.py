"""Kafka topics and message schemas for the producer and (Stage 2) Spark (#3, #50).

No imports from generator/: this module is the contract both sides depend on.

Messages are JSON. Timestamps are ISO-8601 UTC strings ("...Z", #33).
"""

TOPIC_RAW = "transactions.raw"
TOPIC_LABELS = "fraud.labels"
TOPIC_SCORED = "transactions.scored"
TOPIC_ALERTS = "alerts"

# transactions.raw, key = card_id (#18). Exactly these fields. Nothing here may say "fraud" (#41).
RAW_FIELDS = ("txn_id", "card_id", "customer_id", "merchant_id", "mcc", "amount", "currency",
              "channel", "lat", "lon", "status", "event_time")

# Validity rules for a raw txn (#68, #71, #73). Shared by streaming/ingest.py (Spark) and batch/backfill.py (pandas),
# so the stream and the backfill can never accept different messages.
CHANNELS = ("online", "in_store")
STATUSES = ("approved", "declined")
NULLABLE = ("lat", "lon")                   # null for online txns (#41); in-store must have both (#73)
ID_FIELDS = ("txn_id", "card_id", "customer_id", "merchant_id", "mcc", "currency")   # must not be empty strings
MAX_FUTURE_SKEW_S = 3600                    # #71: event_time this far after the Kafka timestamp = bad clock
MAX_AMOUNT = 10**10                         # Decimal(12,2) holds < 10^10 (#73)

# fraud.labels, key = txn_id. One record per fraud txn (#27).
LABEL_FIELDS = ("txn_id", "fraud_pattern", "attack_id", "attack_seq", "label_time")
PATTERNS = ("velocity_burst", "impossible_travel", "amount_spike", "card_testing", "account_takeover")

# transactions.scored, key = card_id (2.06, #83). Every clean txn, allow included: the decision record.
# Features are the numbers the explainer may quote (Stage 5). kafka_ts = when the raw message reached Kafka,
# scored_at = when Spark scored it (latency, 2.11). model_score/model_version = the XGBoost shadow score (#95),
# null without a model; it never changes `action`. Nothing here comes from fraud.labels.
SCORED_FIELDS = RAW_FIELDS + (
    "baseline_source", "baseline_mean", "amount_ratio",
    "card_txns_10m", "card_probes_10m", "card_probe_declines_10m",
    "travel_km", "travel_gap_s", "travel_kmh",
    "reasons", "action", "rules_version", "model_score", "model_version", "kafka_ts", "scored_at")

# alerts, key = entity_id (card_id for txn alerts, merchant_id for merchant alerts) (2.06, #84).
# alert_id is deterministic, so a re-sent alert after a restart can be deduped downstream.
# Fields that don't apply to an alert_type are null (never missing).
ALERT_TYPES = ("txn", "merchant")
ALERT_FIELDS = ("alert_id", "alert_type", "entity_id", "action", "reasons", "event_time",
                "txn_id", "card_id", "customer_id", "merchant_id", "amount",
                "card_ids", "distinct_cards", "decline_share", "rules_version", "scored_at")
