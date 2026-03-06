"""
Lakeflow Spark Declarative Pipeline
UC1: Agentic Field Asset Management & Predictive Maintenance

Raw → Bronze → Silver → Critical_Alerts
"""
import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import *

# ─── THRESHOLDS ───────────────────────────────────────────────────────────────
VIBRATION_CRITICAL_HZ = 80.0
TEMP_CRITICAL_C = 90.0

VOLUME_BASE = "/Volumes/brickcon_field_ops_catalog/field_operations/raw_data"

# ─── BRONZE: Asset Registry ───────────────────────────────────────────────────
@dlt.table(
    name="bronze_asset_registry",
    comment="Raw asset registry ingested from Volume",
    table_properties={"quality": "bronze"}
)
def bronze_asset_registry():
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{VOLUME_BASE}/assets/")
    )

# ─── BRONZE: Sensor Telemetry ─────────────────────────────────────────────────
@dlt.table(
    name="bronze_sensor_telemetry",
    comment="Raw IoT telemetry from wind turbine sensors",
    table_properties={"quality": "bronze"}
)
def bronze_sensor_telemetry():
    return (
        spark.read
        .option("multiline", True)
        .json(f"{VOLUME_BASE}/telemetry/")
    )

# ─── BRONZE: Maintenance History ──────────────────────────────────────────────
@dlt.table(
    name="bronze_maintenance_history",
    comment="Historical maintenance records from field operations",
    table_properties={"quality": "bronze"}
)
def bronze_maintenance_history():
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{VOLUME_BASE}/maintenance/")
    )

# ─── SILVER: Clean Telemetry ──────────────────────────────────────────────────
@dlt.table(
    name="silver_sensor_telemetry",
    comment="Cleaned and enriched telemetry with anomaly flags",
    table_properties={"quality": "silver", "delta.enableChangeDataFeed": "true"}
)
@dlt.expect_or_drop("valid_asset_id", "asset_id IS NOT NULL")
@dlt.expect_or_drop("valid_vibration", "vibration_hz >= 0 AND vibration_hz < 500")
@dlt.expect_or_drop("valid_temperature", "temperature_c >= -20 AND temperature_c < 200")
def silver_sensor_telemetry():
    return (
        dlt.read("bronze_sensor_telemetry")
        .withColumn("timestamp", F.to_timestamp("timestamp"))
        .withColumn("event_date", F.to_date("timestamp"))
        .withColumn("is_vibration_critical", F.col("vibration_hz") > VIBRATION_CRITICAL_HZ)
        .withColumn("is_temp_critical", F.col("temperature_c") > TEMP_CRITICAL_C)
        .withColumn("is_anomaly",
            (F.col("vibration_hz") > VIBRATION_CRITICAL_HZ) |
            (F.col("temperature_c") > TEMP_CRITICAL_C)
        )
        .withColumn("severity",
            F.when(
                (F.col("vibration_hz") > 90) | (F.col("temperature_c") > 100), "CRITICAL"
            ).when(
                (F.col("vibration_hz") > VIBRATION_CRITICAL_HZ) | (F.col("temperature_c") > TEMP_CRITICAL_C), "WARNING"
            ).otherwise("NORMAL")
        )
        .withColumn("ingest_ts", F.current_timestamp())
    )

# ─── SILVER: Asset Registry ───────────────────────────────────────────────────
@dlt.table(
    name="silver_asset_registry",
    comment="Validated asset registry",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_asset_id", "asset_id IS NOT NULL")
def silver_asset_registry():
    return (
        dlt.read("bronze_asset_registry")
        .withColumn("installation_date", F.to_date("installation_date"))
        .withColumn("asset_age_years",
            F.round(F.datediff(F.current_date(), F.col("installation_date")) / 365.25, 1)
        )
    )

# ─── GOLD: Critical Alerts ────────────────────────────────────────────────────
@dlt.table(
    name="gold_critical_alerts",
    comment="Active critical alerts requiring immediate field intervention",
    table_properties={
        "quality": "gold",
        "delta.enableChangeDataFeed": "true"
    }
)
def gold_critical_alerts():
    telemetry = dlt.read("silver_sensor_telemetry")
    assets = dlt.read("silver_asset_registry")

    # Get latest anomalous reading per asset
    window = (
        telemetry
        .filter(F.col("is_anomaly") == True)
        .groupBy("asset_id")
        .agg(
            F.max("timestamp").alias("last_anomaly_ts"),
            F.avg("vibration_hz").alias("avg_vibration_hz"),
            F.max("vibration_hz").alias("max_vibration_hz"),
            F.avg("temperature_c").alias("avg_temperature_c"),
            F.max("temperature_c").alias("max_temperature_c"),
            F.count("*").alias("anomaly_count"),
            F.first("failure_type").alias("failure_type"),
            F.max("severity").alias("severity"),
        )
    )

    return (
        window
        .join(assets.select(
            "asset_id", "model", "site", "serial_number", "manual_ref",
            "latitude", "longitude", "hub_height_m", "asset_age_years"
        ), on="asset_id", how="left")
        .withColumn("alert_id", F.concat(F.lit("ALERT-"), F.col("asset_id"), F.lit("-"),
                                          F.date_format(F.col("last_anomaly_ts"), "yyyyMMddHH")))
        .withColumn("alert_status", F.lit("OPEN"))
        .withColumn("created_at", F.current_timestamp())
    )

# ─── GOLD: Asset Health Summary ───────────────────────────────────────────────
@dlt.table(
    name="gold_asset_health",
    comment="Overall health dashboard per asset - last 24 hours",
    table_properties={"quality": "gold"}
)
def gold_asset_health():
    telemetry = dlt.read("silver_sensor_telemetry")
    assets = dlt.read("silver_asset_registry")

    last_24h = telemetry.filter(
        F.col("timestamp") >= F.date_sub(F.current_date(), 1)
    )

    health = (
        last_24h
        .groupBy("asset_id")
        .agg(
            F.avg("vibration_hz").alias("avg_vibration_hz"),
            F.max("vibration_hz").alias("max_vibration_hz"),
            F.avg("temperature_c").alias("avg_temperature_c"),
            F.avg("power_output_kw").alias("avg_power_kw"),
            F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_readings"),
            F.count("*").alias("total_readings"),
            F.max("timestamp").alias("last_reading_ts"),
        )
        .withColumn("anomaly_rate_pct",
            F.round(F.col("anomaly_readings") / F.col("total_readings") * 100, 1)
        )
        .withColumn("health_score",
            F.when(F.col("anomaly_rate_pct") > 20, F.lit(20.0))
            .when(F.col("anomaly_rate_pct") > 10, F.lit(60.0))
            .otherwise(F.lit(95.0))
        )
    )

    return (
        health
        .join(assets.select("asset_id", "model", "site", "status", "serial_number"),
              on="asset_id", how="left")
    )
