import json, os, re, glob, io, contextlib, time, statistics
from pyspark.sql import SparkSession, functions as F, Window
EDA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "results", "eda"); P = f"{EDA}/pilots"; D = os.path.expanduser("~/data/otto/pilot_out/plan-events")
os.makedirs(D, exist_ok=True); PCT = 10
spark = (SparkSession.builder.master("local[8]").appName("plan_check").config("spark.driver.memory", "8g").config("spark.sql.shuffle.partitions", 64)
         .config("spark.sql.adaptive.enabled", "false").config("spark.ui.enabled", "false").config("spark.eventLog.enabled", "true")
         .config("spark.eventLog.dir", "file://" + D).config("spark.eventLog.compress", "false").config("spark.eventLog.rolling.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR"); app_id = spark.sparkContext.applicationId
ev = spark.read.parquet(os.path.expanduser("~/data/otto/train.parquet")).filter((F.col("session") % 100) < PCT)
w = Window.partitionBy("session").orderBy(F.col("ts").desc(), F.col("idx").desc())
last = ev.withColumn("r", F.row_number().over(w)).filter(F.col("r") <= 30).select("session", "aid", "ts")
b = last.select(F.col("session"), F.col("aid").alias("aid_b"), F.col("ts").alias("ts_b"))
pairs = last.join(b, "session").filter((F.col("aid") != F.col("aid_b")) & (F.abs(F.col("ts") - F.col("ts_b")) <= 86400)).select("aid", "aid_b")
agg = pairs.groupBy("aid", "aid_b").count()
buf = io.StringIO()
with contextlib.redirect_stdout(buf): agg.explain("formatted")
plan = buf.getvalue(); open(f"{P}/spark_plan_10pct.txt", "w").write(plan)
t0 = time.time(); res = agg.agg(F.count("*").alias("distinct"), F.sum("count").alias("raw")).collect()[0]; wall = time.time() - t0
spark.stop()
# plan analysis
exchanges = re.findall(r"\(\d+\) Exchange\n(?:.*\n){0,6}?Arguments: \[?(.*?)\]?,? ", plan)
ex_lines = [l for l in plan.splitlines() if "Exchange" in l]
ex_args = re.findall(r"\(\d+\) Exchange.*?\nInput \[\d+\]: .*?\nArguments: (.*)", plan)
hash_agg = re.findall(r"\(\d+\) HashAggregate.*?\n(?:.*\n){0,5}?Functions \[\d+\]: \[(.*?)\]", plan)
# event log per stage
stages, names, tasks = {}, {}, {}
logf = [f for f in glob.glob(f"{D}/{app_id}*") if os.path.isfile(f)][0]
for line in open(logf):
    e = json.loads(line)
    if e["Event"] == "SparkListenerStageSubmitted": names[e["Stage Info"]["Stage ID"]] = e["Stage Info"]["Stage Name"]
    if e["Event"] == "SparkListenerTaskEnd":
        sid = e["Stage ID"]; m = e.get("Task Metrics") or {}; s = stages.setdefault(sid, {"write": 0, "read": 0, "tasks": 0, "dur": []})
        s["write"] += m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
        s["read"] += m.get("Shuffle Read Metrics", {}).get("Remote Bytes Read", 0) + m.get("Shuffle Read Metrics", {}).get("Local Bytes Read", 0)
        s["tasks"] += 1; s["dur"].append(e["Task Info"]["Finish Time"] - e["Task Info"]["Launch Time"])
R = {"app_id": app_id, "pct": PCT, "wall_s": round(wall, 1), "raw_pairs": int(res["raw"]), "distinct_pairs": int(res["distinct"]), "exchange_lines": ex_lines, "exchange_arguments": ex_args,
     "hash_aggregate_functions": hash_agg, "plan_file": f"{P}/spark_plan_10pct.txt",
     "stages": {int(k): {"name": names.get(k, "?")[:50], "tasks": v["tasks"], "shuffle_write_gb": round(v["write"] / 1e9, 3), "shuffle_read_gb": round(v["read"] / 1e9, 3), "median_task_ms": statistics.median(v["dur"]), "max_task_ms": max(v["dur"])} for k, v in sorted(stages.items())},
     "total_shuffle_write_gb": round(sum(v["write"] for v in stages.values()) / 1e9, 3), "total_shuffle_read_gb": round(sum(v["read"] for v in stages.values()) / 1e9, 3)}
json.dump(R, open(f"{P}/spark_plan_check.json", "w"), indent=1); print(json.dumps(R, indent=1))
