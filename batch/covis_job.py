import argparse, json, os, sys, time, platform
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F, Window

ap = argparse.ArgumentParser()
ap.add_argument("--data", required=True)
ap.add_argument("--pct", type=int, default=100)
ap.add_argument("--shuffle-partitions", type=int, default=64)
ap.add_argument("--aqe", choices=["on", "off"], default="off")
ap.add_argument("--cache", choices=["none", "memory", "parquet"], default="parquet")
ap.add_argument("--matrices", choices=["count", "all"], default="count")
ap.add_argument("--out", required=True)
ap.add_argument("--topk", type=int, default=20)
ap.add_argument("--label", default="run")
ap.add_argument("--json", default=None)
ap.add_argument("--master", default=None)
ap.add_argument("--driver-memory", default=None)
ap.add_argument("--eventlog", default=None)
ap.add_argument("--pack-key", choices=["on", "off"], default="off")
ap.add_argument("--cleanup", action="store_true")
a = ap.parse_args()

MAX_EVENTS, WINDOW_S = 30, 24 * 3600
TYPE_W = {0: 1, 1: 6, 2: 3}
P1, P2 = 1000003, 1000000007
T = {}; t_start = time.time()

b = SparkSession.builder.appName(f"covis_{a.label}")
if a.master: b = b.master(a.master)
if a.driver_memory: b = b.config("spark.driver.memory", a.driver_memory)
if a.eventlog:
    b = (b.config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", a.eventlog).config("spark.eventLog.compress", "false")
          .config("spark.eventLog.rolling.enabled", "false").config("spark.eventLog.logStageExecutorMetrics", "true")
          .config("spark.executor.processTreeMetrics.enabled", "true").config("spark.ui.enabled", "false"))
spark = b.getOrCreate(); sc = spark.sparkContext; sc.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", a.shuffle_partitions)
spark.conf.set("spark.sql.adaptive.enabled", "true" if a.aqe == "on" else "false")
T["session_s"] = time.time() - t_start

def timed(name, fn):
    t = time.time(); r = fn(); T[name] = round(time.time() - t, 2); return r

ev = spark.read.parquet(a.data)
if a.pct < 100: ev = ev.filter((F.col("session") % 100) < a.pct)
w = Window.partitionBy("session").orderBy(F.col("ts").desc(), F.col("idx").desc())
last = ev.withColumn("r", F.row_number().over(w)).filter(F.col("r") <= MAX_EVENTS).select("session", "aid", "ts", "type")
rhs = last.select("session", F.col("aid").alias("aid_b"), F.col("ts").alias("ts_b"), F.col("type").alias("type_b"))
pairs = last.join(rhs, "session").filter((F.col("aid") != F.col("aid_b")) & (F.abs(F.col("ts") - F.col("ts_b")) <= WINDOW_S))
aggs = [F.count(F.lit(1)).alias("c")]
if a.matrices == "all":
    tw = F.when(F.col("type_b") == 1, TYPE_W[1]).when(F.col("type_b") == 2, TYPE_W[2]).otherwise(TYPE_W[0])
    buy = ((F.col("type") > 0) & (F.col("type_b") > 0)).cast("long")
    aggs += [F.sum(F.col("ts").cast("long")).alias("s_ts"), F.sum(tw.cast("long")).alias("w_type"), F.sum(buy).alias("c_buy")]
if a.pack_key == "on":
    packed = pairs.groupBy(F.shiftleft(F.col("aid").cast("long"), 32).bitwiseOR(F.col("aid_b").cast("long")).alias("k")).agg(*aggs)
    agg = packed.select(F.shiftright("k", 32).cast("int").alias("aid"), F.col("k").bitwiseAND(F.lit(0xFFFFFFFF)).cast("int").alias("aid_b"), *[c for c in packed.columns if c != "k"])
else:
    agg = pairs.groupBy("aid", "aid_b").agg(*aggs)

def fingerprint(df):
    A, B, C = F.col("aid").cast("long"), F.col("aid_b").cast("long"), F.col("c").cast("long")
    cols = [F.count(F.lit(1)).alias("rows"), F.sum(C).alias("sum_count"), F.sum(A * C).alias("s1"), F.sum(B * C).alias("s2"),
            F.sum(((A * P1 + B) * (C % P1) + C) % P2).alias("h")]
    if a.matrices == "all":
        cols += [F.sum("s_ts").alias("sum_s_ts"), F.sum("w_type").alias("sum_w_type"), F.sum("c_buy").alias("sum_c_buy"),
                 F.sum((F.col("c_buy") > 0).cast("long")).alias("rows_buy")]
    return {k: int(v) for k, v in df.agg(*cols).collect()[0].asDict().items()}

mpath = f"{a.out}/matrix"
if a.cache == "parquet":
    timed("matrix_write_s", lambda: agg.write.mode("overwrite").parquet(mpath))
    agg = spark.read.parquet(mpath)
    fp = timed("fingerprint_s", lambda: fingerprint(agg))
elif a.cache == "memory":
    agg = agg.persist(StorageLevel.MEMORY_AND_DISK)
    fp = timed("matrix_fingerprint_s", lambda: fingerprint(agg))
else:
    fp = timed("matrix_fingerprint_s", lambda: fingerprint(agg))

weights = {"count": F.col("c").cast("long")}
ts_range = None
if a.matrices == "all":
    mm = timed("ts_minmax_s", lambda: ev.agg(F.min("ts").alias("t0"), F.max("ts").alias("t1")).collect()[0])
    t0, t1 = int(mm["t0"]), int(mm["t1"]); ts_range = [t0, t1]
    weights["general"] = F.col("c").cast("long") * F.lit(t1 - t0) + F.lit(3) * (F.col("s_ts") - F.col("c").cast("long") * F.lit(t0))
    weights["cartorder"] = F.col("w_type")
    weights["buy2buy"] = F.col("c_buy")

topk_fp = {}
for name, wexpr in weights.items():
    src = agg.filter(F.col("c_buy") > 0) if name == "buy2buy" else agg
    wk = Window.partitionBy("aid").orderBy(F.col("w").desc(), F.col("aid_b").asc())
    top = src.select("aid", "aid_b", wexpr.alias("w")).withColumn("rn", F.row_number().over(wk)).filter(F.col("rn") <= a.topk)
    tpath = f"{a.out}/topk_{name}"
    timed(f"topk_{name}_s", lambda: top.write.mode("overwrite").parquet(tpath))
    r = spark.read.parquet(tpath).agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("aid").alias("items"), F.sum(F.col("aid_b").cast("long")).alias("sum_aid_b"),
        F.sum(((F.col("aid").cast("long") * P1 + F.col("aid_b").cast("long")) * F.col("rn")) % P2).alias("h")).collect()[0]
    topk_fp[name] = {k: int(v) for k, v in r.asDict().items()}
if a.cache == "memory": agg.unpersist()

T["total_s"] = round(time.time() - t_start, 2); T["session_s"] = round(T["session_s"], 2)
conf = sc.getConf()
R = {"label": a.label, "args": {k: v for k, v in vars(a).items()}, "spark_version": spark.version, "python": platform.python_version(), "app_id": sc.applicationId,
     "conf": {"master": sc.master, "default_parallelism": sc.defaultParallelism,
              **{k: conf.get(k, None) for k in ("spark.executor.memory", "spark.executor.cores", "spark.executor.instances", "spark.driver.memory",
                                                 "spark.dynamicAllocation.enabled", "spark.executor.memoryOverhead", "spark.eventLog.dir")},
              "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"), "aqe": spark.conf.get("spark.sql.adaptive.enabled"),
              "executors_seen": sc._jsc.sc().getExecutorMemoryStatus().size()},
     "ts_range": ts_range, "t_start_epoch": round(t_start, 1), "t_end_epoch": round(time.time(), 1), "timings": T, "fingerprint": fp, "topk": topk_fp}
if a.cleanup:
    jp = sc._jvm.org.apache.hadoop.fs.Path(a.out); jp.getFileSystem(sc._jsc.hadoopConfiguration()).delete(jp, True)
spark.stop()
if a.eventlog and "://" not in a.eventlog.replace("file://", ""):
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    try:
        from parse_eventlog import parse, find_log
        R["eventlog"] = parse(find_log(a.eventlog.replace("file://", ""), R["app_id"]))
    except Exception as e:
        R["eventlog_error"] = repr(e)
print("RESULT_JSON " + json.dumps(R))
if a.json: json.dump(R, open(a.json, "w"), indent=1)
