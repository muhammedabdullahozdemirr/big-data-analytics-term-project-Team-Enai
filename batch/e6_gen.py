import argparse, json, time
from pyspark.sql import SparkSession, functions as F
ap = argparse.ArgumentParser()
ap.add_argument("--data", required=True); ap.add_argument("--dest", required=True); ap.add_argument("--scale", type=int, required=True)
ap.add_argument("--out"); ap.add_argument("--label", default="e6gen"); ap.add_argument("--cleanup", action="store_true")
a = ap.parse_args()
S_OFF, A_OFF = 13_000_000, 2_000_000
t0 = time.time(); spark = SparkSession.builder.appName(a.label).getOrCreate(); spark.sparkContext.setLogLevel("ERROR")
ev = spark.read.parquet(a.data); out = None
for i in range(a.scale):
    p = ev.select((F.col("session") + F.lit(i * S_OFF)).cast("int").alias("session"), (F.col("aid") + F.lit(i * A_OFF)).cast("int").alias("aid"), "ts", "type", "idx")
    out = p if out is None else out.unionByName(p)
out.write.mode("overwrite").parquet(a.dest)
d = spark.read.parquet(a.dest)
r = d.agg(F.count(F.lit(1)).alias("events"), F.countDistinct("session").alias("sessions"), F.countDistinct("aid").alias("items"), F.max("session").alias("max_session"), F.max("aid").alias("max_aid")).collect()[0].asDict()
R = {"label": a.label, "scale": a.scale, "dest": a.dest, "session_offset": S_OFF, "aid_offset": A_OFF, "schema": d.schema.simpleString(), "files": len(d.inputFiles()),
     "stats": {k: int(v) for k, v in r.items()}, "timings": {"total_s": round(time.time() - t0, 2)}, "spark_version": spark.version}
print("RESULT_JSON " + json.dumps(R))
