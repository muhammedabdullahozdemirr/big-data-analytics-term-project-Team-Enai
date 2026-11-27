import argparse, json, os, subprocess, sys, time, platform
from pyspark.sql import SparkSession, functions as F, Window

ap = argparse.ArgumentParser()
ap.add_argument("--data", required=True)
ap.add_argument("--test", required=True)
ap.add_argument("--labels", required=True)
ap.add_argument("--recs-py", required=True)
ap.add_argument("--eval-py", required=True)
ap.add_argument("--pct", type=int, default=100)
ap.add_argument("--shuffle-partitions", type=int, default=64)
ap.add_argument("--aqe", choices=["on", "off"], default="off")
ap.add_argument("--out", required=True)
ap.add_argument("--work", default="/tmp/recall_work")
ap.add_argument("--topk-out", default=None)
ap.add_argument("--topk", type=int, default=20)
ap.add_argument("--label", default="recall")
ap.add_argument("--json", default=None)
ap.add_argument("--master", default=None)
ap.add_argument("--driver-memory", default=None)
ap.add_argument("--pip", default=None)
ap.add_argument("--cleanup", action="store_true")
a = ap.parse_args()

MAX_EVENTS, WINDOW_S = 30, 24 * 3600
TYPE_W = {0: 1, 1: 6, 2: 3}
P1, P2 = 1000003, 1000000007
T = {}; t_start = time.time()

b = SparkSession.builder.appName(f"recall_{a.label}")
if a.master: b = b.master(a.master)
if a.driver_memory: b = b.config("spark.driver.memory", a.driver_memory)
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
tw = F.when(F.col("type_b") == 1, TYPE_W[1]).when(F.col("type_b") == 2, TYPE_W[2]).otherwise(TYPE_W[0])
buy = ((F.col("type") > 0) & (F.col("type_b") > 0)).cast("long")
agg = pairs.groupBy("aid", "aid_b").agg(F.count(F.lit(1)).alias("c"), F.sum(F.col("ts").cast("long")).alias("s_ts"), F.sum(tw.cast("long")).alias("w_type"), F.sum(buy).alias("c_buy"))

mpath = f"{a.out}/matrix"
timed("matrix_write_s", lambda: agg.write.mode("overwrite").parquet(mpath))
agg = spark.read.parquet(mpath)
A, B, C = F.col("aid").cast("long"), F.col("aid_b").cast("long"), F.col("c").cast("long")
fp = timed("fingerprint_s", lambda: {k: int(v) for k, v in agg.agg(F.count(F.lit(1)).alias("rows"), F.sum(C).alias("sum_count"), F.sum(A * C).alias("s1"), F.sum(B * C).alias("s2"),
    F.sum(((A * P1 + B) * (C % P1) + C) % P2).alias("h"), F.sum("s_ts").alias("sum_s_ts"), F.sum("w_type").alias("sum_w_type"), F.sum("c_buy").alias("sum_c_buy"),
    F.sum((F.col("c_buy") > 0).cast("long")).alias("rows_buy")).collect()[0].asDict().items()})
st = timed("train_stats_s", lambda: ev.agg(F.min("ts").alias("t0"), F.max("ts").alias("t1"), F.count(F.lit(1)).alias("events"), F.countDistinct("session").alias("sessions")).collect()[0])
t0, t1 = int(st["t0"]), int(st["t1"])
pop = timed("popularity_s", lambda: [int(r["aid"]) for r in spark.read.parquet(a.data).groupBy("aid").count().orderBy(F.col("count").desc(), F.col("aid").asc()).limit(20).collect()])

weights = {"count": F.col("c").cast("long"),
           "general": F.col("c").cast("long") * F.lit(t1 - t0) + F.lit(3) * (F.col("s_ts") - F.col("c").cast("long") * F.lit(t0)),
           "cartorder": F.col("w_type"), "buy2buy": F.col("c_buy")}
topk_fp = {}
for name, wexpr in weights.items():
    src = agg.filter(F.col("c_buy") > 0) if name == "buy2buy" else agg
    wk = Window.partitionBy("aid").orderBy(F.col("w").desc(), F.col("aid_b").asc())
    top = src.select("aid", "aid_b", wexpr.alias("w")).withColumn("rn", F.row_number().over(wk)).filter(F.col("rn") <= a.topk)
    tpath = f"{a.topk_out or a.out}/topk_{name}"
    timed(f"topk_{name}_s", lambda: top.coalesce(8).write.mode("overwrite").parquet(tpath))
    r = spark.read.parquet(tpath).agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("aid").alias("items"), F.sum(F.col("aid_b").cast("long")).alias("sum_aid_b"),
        F.sum(((F.col("aid").cast("long") * P1 + F.col("aid_b").cast("long")) * F.col("rn")) % P2).alias("h")).collect()[0]
    topk_fp[name] = {k: int(v) for k, v in r.asDict().items()}

jvm = sc._jvm; hconf = sc._jsc.hadoopConfiguration()
def fetch(src, dst):
    p = jvm.org.apache.hadoop.fs.Path(src); fs = p.getFileSystem(hconf)
    if os.path.exists(dst): subprocess.run(["rm", "-rf", dst])
    fs.copyToLocalFile(False, p, jvm.org.apache.hadoop.fs.Path("file://" + dst), True)
os.makedirs(f"{a.work}/src", exist_ok=True)
def fetch_all():
    for name in weights: fetch(f"{a.topk_out or a.out}/topk_{name}", f"{a.work}/topk_{name}")
    fetch(a.test, f"{a.work}/test_sessions.parquet"); fetch(a.labels, f"{a.work}/test_labels.jsonl")
    fetch(a.recs_py, f"{a.work}/recs.py"); fetch(a.eval_py, f"{a.work}/src/evaluate.py")
timed("fetch_s", fetch_all)
conf = sc.getConf()
R = {"label": a.label, "args": vars(a), "spark_version": spark.version, "python": platform.python_version(), "app_id": sc.applicationId,
     "conf": {"master": sc.master, "default_parallelism": sc.defaultParallelism,
              **{k: conf.get(k, None) for k in ("spark.executor.memory", "spark.executor.cores", "spark.executor.instances", "spark.driver.memory", "spark.dynamicAllocation.enabled", "spark.executor.memoryOverhead")},
              "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"), "aqe": spark.conf.get("spark.sql.adaptive.enabled"), "executors_seen": sc._jsc.sc().getExecutorMemoryStatus().size()},
     "train": {"events": int(st["events"]), "sessions": int(st["sessions"]), "ts_range": [t0, t1]}, "popularity_top20": pop, "fingerprint": fp, "topk": topk_fp, "t_start_epoch": round(t_start, 1)}
if a.cleanup:
    jp = jvm.org.apache.hadoop.fs.Path(a.out); jp.getFileSystem(hconf).delete(jp, True)
T["spark_total_s"] = round(time.time() - t_start, 2)
spark.stop()

try:
    if a.pip:
        lib = f"{a.work}/pylib"
        timed("pip_s", lambda: subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--target", lib] + a.pip.split(","), check=True))
        sys.path.insert(0, lib)
    sys.path.insert(0, a.work)
    import polars as pl
    from recs import recommend, evaluate
    R["polars"] = pl.__version__
    test = pl.read_parquet(f"{a.work}/test_sessions.parquet"); R["test"] = {"events": test.height, "sessions": test["session"].n_unique()}
    R["recall20"] = {}; preds = {}
    for name in weights:
        nb = pl.read_parquet(f"{a.work}/topk_{name}/*.parquet").select(pl.col("aid").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("w").cast(pl.Float64))
        if name == "general": nb = nb.with_columns(pl.col("w") / float(t1 - t0))
        t = time.time(); pred = recommend(test, nb, pop); T[f"recs_{name}_s"] = round(time.time() - t, 2)
        t = time.time(); e = evaluate(pred, f"{a.work}/test_labels.jsonl", a.work); T[f"eval_{name}_s"] = round(time.time() - t, 2)
        e["neighbour_rows"] = nb.height; e["items_with_neighbours"] = nb["aid"].n_unique(); e["pred_sessions"] = pred.height; e["max_w"] = float(nb["w"].max())
        R["recall20"][name] = e; del nb, pred
    t = time.time(); pred = recommend(test, pl.DataFrame(schema={"aid": pl.Int32, "aid_b": pl.Int32, "w": pl.Float64}), pop)
    R["recall20"]["popularity_fill_only"] = evaluate(pred, f"{a.work}/test_labels.jsonl", a.work); T["popfill_s"] = round(time.time() - t, 2)
except Exception as e:
    import traceback; R["recall_error"] = repr(e); R["recall_traceback"] = traceback.format_exc()[-3000:]
T["total_s"] = round(time.time() - t_start, 2); T["session_s"] = round(T["session_s"], 2)
R["timings"] = T; R["t_end_epoch"] = round(time.time(), 1)
print("RESULT_JSON " + json.dumps(R))
if a.json: json.dump(R, open(a.json, "w"), indent=1)
