"""One run per DataFrame. Live windows include history, never RGB revisions."""

import math

from pyspark.sql import Window
from pyspark.sql import functions as F

TELE = "schema_version string, run_id string, frame_id long, simulation_timestamp double, x_m double, y_m double, z_m double, yaw_deg double, speed_mps double, throttle double, brake double, steer double"
FRAMES = [s.split()[0] for s in TELE.split(",")] + ["accel_mps2", "rgb_key"]
DERIVED = "schema_version run_id frame_id elapsed_s progress_m remaining_m jerk_mps3 brake_on brake_onset".split()


def compute(df, meta, origin, live=False):
    sc = meta["scenario"]
    dt = sc["fixed_delta_seconds"]
    yaw = math.radians(sc["spawn_yaw_deg"])
    start = meta["first_frame_id"]
    c = F.col
    win = Window.partitionBy("run_id").orderBy("frame_id")

    def prev(name):
        return F.lag(name).over(win)

    consecutive = c("frame_id") == prev("frame_id") + 1
    progress = (c("x_m") - origin[0]) * math.cos(yaw) + (
        c("y_m") - origin[1]
    ) * math.sin(yaw)
    brake = c("brake") >= 0.05
    prior_brake = prev("brake") >= 0.05
    # Build the independent expressions in one projection per micro-batch.
    result = df.withColumns(
        {
            "elapsed_s": F.round((c("frame_id") - start) * dt, 6),
            "progress_m": F.round(progress, 6),
            "remaining_m": F.round(sc["target_distance_m"] - progress, 6),
            "brake_on": brake,
            "brake_onset": brake
            & (
                (c("frame_id") == start)
                | F.coalesce(consecutive & ~prior_brake, F.lit(False))
            ),
            "accel_mps2": F.when(
                consecutive, F.round((c("speed_mps") - prev("speed_mps")) / dt, 6)
            ),
        }
    ).withColumn(
        "jerk_mps3",
        F.when(consecutive, F.round((c("accel_mps2") - prev("accel_mps2")) / dt, 6)),
    )
    if not live:
        return result
    window = (
        Window.partitionBy("run_id")
        .orderBy(F.round(c("simulation_timestamp") * 1000000).cast("long"))
        .rangeBetween(-4999999, 0)
    )
    low = F.min("accel_mps2").over(window)
    return result.withColumn(
        "speed_mean_5s_mps", F.round(F.avg("speed_mps").over(window), 6)
    ).withColumn(
        "peak_decel_5s_mps2", F.when(low.isNotNull(), F.greatest(F.lit(0.0), -low))
    )
