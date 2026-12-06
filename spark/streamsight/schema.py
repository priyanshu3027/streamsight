"""The telemetry contract: expected fields, which are mandatory, and sane ranges."""

from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

TELEMETRY_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("robot_id", StringType()),
        StructField("mission_id", StringType()),
        StructField("seq", LongType()),
        # Kept as text and parsed separately so a bad timestamp can be reported as such.
        StructField("event_time", StringType()),
        StructField("depth_m", DoubleType()),
        StructField("pressure_bar", DoubleType()),
        StructField("water_temp_c", DoubleType()),
        StructField("internal_temp_c", DoubleType()),
        StructField("battery_pct", DoubleType()),
        StructField("thruster_current_a", DoubleType()),
        StructField("heading_deg", DoubleType()),
    ]
)

REQUIRED_FIELDS = (
    "event_id",
    "robot_id",
    "event_time",
    "depth_m",
    "pressure_bar",
    "water_temp_c",
    "internal_temp_c",
    "battery_pct",
    "thruster_current_a",
)

# Physically plausible limits (inclusive). Anything outside is a broken sensor
# or a broken producer, not an anomaly worth alerting on.
VALID_RANGES = {
    "depth_m": (0.0, 500.0),
    "pressure_bar": (0.5, 60.0),
    "water_temp_c": (-5.0, 50.0),
    "internal_temp_c": (-20.0, 150.0),
    "battery_pct": (0.0, 100.0),
    "thruster_current_a": (0.0, 60.0),
}

# Hydrostatic model used to cross-check the pressure sensor against depth.
SURFACE_PRESSURE_BAR = 1.013
BAR_PER_METRE = 0.0981
