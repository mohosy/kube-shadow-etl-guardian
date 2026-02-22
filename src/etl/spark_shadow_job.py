from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Primary/shadow summary transform")
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--variant", required=True, choices=["primary", "shadow"])
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--torque-multiplier", type=float, default=1.0)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = SparkSession.builder.appName(f"shadow-etl-{args.variant}").getOrCreate()

    events = spark.read.json(args.input)
    scaled = events.withColumn(
        "torque_nm", events["torque_nm"] * args.torque_multiplier
    ).withColumn("motion_jitter_mm", events["motion_jitter_mm"] * args.torque_multiplier)

    summary = scaled.groupBy("phase").agg(
        F.countDistinct("session_id").alias("session_count"),
        F.avg("torque_nm").alias("avg_torque_nm"),
        F.percentile_approx("motion_jitter_mm", 0.95).alias("jitter_p95_mm"),
        F.sum(F.when(F.col("anomaly_flag"), F.lit(1)).otherwise(F.lit(0))).alias("anomaly_events"),
        F.sum(F.when(F.col("packet_loss_pct") > F.lit(1.5), F.lit(1)).otherwise(F.lit(0))).alias(
            "unstable_packets"
        ),
    )
    summary = (
        summary.withColumn("batch_id", F.lit(args.batch_id))
        .withColumn("variant", F.lit(args.variant))
        .withColumn(
            "loaded_at_utc", F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'")
        )
        .select(
            "batch_id",
            "variant",
            "phase",
            "session_count",
            "avg_torque_nm",
            "jitter_p95_mm",
            "anomaly_events",
            "unstable_packets",
            "loaded_at_utc",
        )
    )

    summary.write.mode("overwrite").parquet(args.output)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
