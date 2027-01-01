import sys, json, time, os
TOPIC, OUT, RUN_S, TRIG = sys.argv[1], sys.argv[2], float(sys.argv[3]), sys.argv[4]
from pyspark.sql import SparkSession, functions as F, types as T
spark = (SparkSession.builder.master("local[4]").appName("otto_stream").config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", "8")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0").config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sch = T.StructType([T.StructField("session", T.IntegerType()), T.StructField("aid", T.IntegerType()), T.StructField("ts", T.IntegerType()), T.StructField("type", T.IntegerType()), T.StructField("idx", T.IntegerType())])
raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("subscribe", TOPIC).option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 2_000_000).load())
ev = raw.select(F.from_json(F.col("value").cast("string"), sch).alias("e")).select("e.*")
stats = {"batches": []}
def proc(df, bid):
    t = time.time(); df = df.cache(); n = df.count()
    b = df.select("session", F.col("aid").alias("aid_b"), F.col("ts").alias("ts_b"))
    pairs = df.join(b, "session").filter((F.col("aid") != F.col("aid_b")) & (F.abs(F.col("ts") - F.col("ts_b")) <= 86400)).groupBy("aid", "aid_b").count()
    npairs = pairs.count(); df.unpersist()
    stats["batches"].append({"batch": bid, "events": n, "distinct_pairs": npairs, "foreach_batch_s": round(time.time() - t, 2)}); json.dump(stats, open(OUT + ".partial", "w"))
q = ev.writeStream.foreachBatch(proc).trigger(processingTime=TRIG).option("checkpointLocation", f"/tmp/otto_ckpt_{int(time.time())}").start()
print("QUERY_STARTED", flush=True); t0 = time.time()
while time.time() - t0 < RUN_S: time.sleep(2)
q.stop()
prog = [json.loads(p.json() if callable(p.json) else p.json) for p in q.recentProgress]
pr = [{"batchId": p["batchId"], "numInputRows": p["numInputRows"], "inputRowsPerSecond": p.get("inputRowsPerSecond"), "processedRowsPerSecond": p.get("processedRowsPerSecond"),
       "triggerExecution_ms": p["durationMs"].get("triggerExecution"), "addBatch_ms": p["durationMs"].get("addBatch")} for p in prog]
nz = [p for p in pr if p["numInputRows"] > 0]
R = {"trigger": TRIG, "run_s": RUN_S, "progress": pr, "foreach_batch": stats["batches"],
     "summary": {"batches_with_data": len(nz), "total_input_rows": sum(p["numInputRows"] for p in nz), "max_input_rows_per_s": max((p["inputRowsPerSecond"] or 0) for p in nz) if nz else None,
                 "mean_processed_rows_per_s": round(sum((p["processedRowsPerSecond"] or 0) for p in nz) / len(nz), 1) if nz else None,
                 "median_trigger_ms": sorted(p["triggerExecution_ms"] for p in nz)[len(nz) // 2] if nz else None, "max_trigger_ms": max(p["triggerExecution_ms"] for p in nz) if nz else None}}
json.dump(R, open(OUT, "w"), indent=1); print(json.dumps(R["summary"])); spark.stop()
