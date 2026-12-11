"""CDR message schema for Spark Structured Streaming (Member 2)."""

from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Explicit schema for raw CDR JSON from Kafka / files.
# Times stay as String first; we cast to Timestamp later with UTC.
CDR_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("subscriber_id", StringType(), False),
        StructField("cell_id", StringType(), False),
        StructField("start_ts", StringType(), False),
        StructField("end_ts", StringType(), False),
        StructField("outcome", StringType(), False),
        StructField("schema_version", IntegerType(), False),
    ]
)

ALLOWED_OUTCOMES = ("COMPLETED", "DROPPED", "FAILED")
SUPPORTED_SCHEMA_VERSIONS = (1,)
