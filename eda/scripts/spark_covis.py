import sys, json, time, os, argparse, glob
ap = argparse.ArgumentParser()
ap.add_argument("--pq", required=True); ap.add_argument("--pct", type=int, required=True); ap.add_argument("--master", default="local[4]")
ap.add_argument("--salt", type=int, default=0); ap.add_argument("--out", default=None); ap.add_argument("--json", required=True)
ap.add_argument("--driver-mem", default="8g"); ap.add_argument("--nosort", action="store_true"); ap.add_argument("--shuffle-parts", type=int, default=64); ap.add_argument("--eventdir", required=True)
a = ap.parse_args()
os.makedirs(a.eventdir, exist_ok=True)
from pyspark.sql import SparkSession, functions as F, Window
t0 = time.time()
spark = (SparkSession.builder.master(a.master).appName(f"covis_{a.pct}_{a.master}_salt{a.salt}")
         .config("spark.driver.memory", a.driver_mem).config("spark.sql.shuffle.partitions", a.shuffle_parts)
         .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", "file://" + a.eventdir).config("spark.eventLog.compress", "false").config("spark.eventLog.rolling.enabled", "false")
         .config("spark.ui.enabled", "false").config("spark.sql.adaptive.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR"); app_id = spark.sparkContext.applicationId
import threading, psutil
peak = {"rss": 0, "stop": False}
def sampler():
    me = psutil.Process()
    while not peak["stop"]:
        try: peak["rss"] = max(peak["rss"], sum(c.memory_info().rss for c in me.children(recursive=True) if "java" in c.name().lower()))
        except Exception: pass
        time.sleep(0.5)
threading.Thread(target=sampler, daemon=True).start()
ev = spark.read.parquet(a.pq).filter((F.col("session") % 100) < a.pct)
w = Window.partitionBy("session").orderBy(F.col("ts").desc(), F.col("idx").desc())
last = ev.withColumn("r", F.row_number().over(w)).filter(F.col("r") <= 30).select("session", "aid", "ts")
b = last.select(F.col("session"), F.col("aid").alias("aid_b"), F.col("ts").alias("ts_b"))
pairs = last.join(b, "session").filter((F.col("aid") != F.col("aid_b")) & (F.abs(F.col("ts") - F.col("ts_b")) <= 86400)).select("aid", "aid_b")
if a.salt > 0:
    agg = (pairs.withColumn("s", (F.rand(seed=1) * a.salt).cast("int")).groupBy("aid", "s", "aid_b").count()
                .groupBy("aid", "aid_b").agg(F.sum("count").alias("count")))
else:
    agg = pairs.groupBy("aid", "aid_b").count()
t1 = time.time()
if a.out:
    (agg if a.nosort else agg.orderBy("aid", "aid_b")).write.mode("overwrite").parquet(a.out)
    res = spark.read.parquet(a.out).agg(F.count("*").alias("distinct"), F.sum("count").alias("raw")).collect()[0]
else:
    res = agg.agg(F.count("*").alias("distinct"), F.sum("count").alias("raw")).collect()[0]
t2 = time.time()
peak["stop"] = True; spark.stop()
# parse event log
import statistics
logf = [f for f in glob.glob(f"{a.eventdir}/{app_id}*") if not f.endswith(".inprogress") and os.path.isfile(f)]
stages, sw, sr, names, spm, spd = {}, 0, 0, {}, 0, 0
for line in open(logf[0]):
    e = json.loads(line)
    if e["Event"] == "SparkListenerStageSubmitted":
        names[e["Stage Info"]["Stage ID"]] = e["Stage Info"]["Stage Name"]
    if e["Event"] == "SparkListenerTaskEnd":
        sid = e["Stage ID"]; ti = e["Task Info"]; m = e.get("Task Metrics") or {}
        d = ti["Finish Time"] - ti["Launch Time"]
        stages.setdefault(sid, []).append(d)
        sw += m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
        sr += m.get("Shuffle Read Metrics", {}).get("Remote Bytes Read", 0) + m.get("Shuffle Read Metrics", {}).get("Local Bytes Read", 0)
        spm += m.get("Memory Bytes Spilled", 0); spd += m.get("Disk Bytes Spilled", 0)
st = {int(k): {"name": names.get(k, "?")[:60], "tasks": len(v), "max_ms": max(v), "median_ms": statistics.median(v), "p90_ms": sorted(v)[int(len(v) * .9)], "max_over_median": round(max(v) / max(statistics.median(v), 1), 2), "sum_ms": sum(v)} for k, v in stages.items()}
R = {"app_id": app_id, "pct": a.pct, "master": a.master, "salt": a.salt, "shuffle_partitions": a.shuffle_parts, "driver_mem": a.driver_mem,
     "raw_pairs": int(res["raw"]), "distinct_pairs": int(res["distinct"]), "t_total_s": round(t2 - t0, 1), "t_compute_s": round(t2 - t1, 1), "t_startup_s": round(t1 - t0, 1),
     "shuffle_write_bytes": sw, "shuffle_read_bytes": sr, "shuffle_write_gb": round(sw / 1e9, 3), "memory_bytes_spilled": spm, "disk_bytes_spilled": spd, "disk_spilled_gb": round(spd / 1e9, 3), "jvm_peak_rss_gib": round(peak["rss"] / 2**30, 2), "stages": st, "event_log": logf[0]}
json.dump(R, open(a.json, "w"), indent=1); print(json.dumps({k: v for k, v in R.items() if k != "stages"}))
