import os, json, time, argparse, shutil, statistics
import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StatefulProcessor
from buffer import step, H

ap = argparse.ArgumentParser()
ap.add_argument("--topic", required=True)
ap.add_argument("--run", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--trigger", default="5 seconds")
ap.add_argument("--expect", type=int, default=0)
ap.add_argument("--max-offsets", type=int, default=0)
ap.add_argument("--watermark", default="10 minutes")
ap.add_argument("--timeout-s", type=float, default=600)
ap.add_argument("--driver-mem", default="4g")
ap.add_argument("--cores", type=int, default=4)
ap.add_argument("--resume", action="store_true")
ap.add_argument("--root", default=os.path.expanduser("~/data/otto/streaming"))
a = ap.parse_args()

HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.path.join(a.root, a.run); DELTAS = os.path.join(RUN, "deltas"); CKPT = os.path.join(RUN, "checkpoint")
if not a.resume: shutil.rmtree(RUN, ignore_errors=True); os.makedirs(RUN)

spark = (SparkSession.builder.master(f"local[{a.cores}]").appName("otto_stream_stateful").config("spark.driver.memory", a.driver_mem)
         .config("spark.sql.shuffle.partitions", "8").config("spark.ui.enabled", "false")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")
         .config("spark.sql.streaming.stateStore.providerClass", "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
         .config("spark.sql.streaming.numRecentProgressUpdates", "100000").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sparkContext.addPyFile(os.path.join(HERE, "buffer.py"))


class PairBuffer(StatefulProcessor):
    def init(self, handle):
        self.h = handle
        self.buf = handle.getListState("buf", "aid int, ts int, type int, idx int")

    def handleInputRows(self, key, rows, timerValues):
        pdf = pd.concat(list(rows)).sort_values(["ts", "idx"])
        buf = [tuple(int(x) for x in r) for r in self.buf.get()]
        old = {b[3] for b in buf}
        xa, xb, xc, xt = [], [], [], []
        for ev in zip(pdf["aid"].tolist(), pdf["ts"].tolist(), pdf["type"].tolist(), pdf["idx"].tolist()):
            buf, partners = step(buf, ev)
            for p in partners:
                c = int(p[3] in old)
                xa += [p[0], ev[0]]; xb += [ev[0], p[0]]; xc += [c, c]; xt += [ev[1], ev[1]]
        self.buf.put(buf)
        self.h.registerTimer((buf[-1][1] + H + 1) * 1000)
        if xa: yield pd.DataFrame({"aid_a": xa, "aid_b": xb, "cross": xc, "ts": xt})

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
        last = max((int(r[1]) for r in self.buf.get()), default=None)
        if last is not None and (last + H + 1) * 1000 <= expiredTimerInfo.getExpiryTimeInMs():
            self.buf.clear()
        return iter([])

    def close(self):
        pass


src = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("subscribe", a.topic).option("startingOffsets", "earliest")
if a.max_offsets: src = src.option("maxOffsetsPerTrigger", a.max_offsets)
ev = (src.load().select(F.from_json(F.col("value").cast("string"), "session int, aid int, ts int, type int, idx int").alias("e")).select("e.*")
      .withColumn("et", F.col("ts").cast("timestamp")).withWatermark("et", a.watermark))
pairs = ev.groupBy("session").transformWithStateInPandas(statefulProcessor=PairBuffer(), outputStructType="aid_a int, aid_b int, cross int, ts int",
                                                         outputMode="Append", timeMode="EventTime")


def sink(df, bid):
    (df.groupBy("aid_a", "aid_b", F.floor(F.col("ts") / 3600).cast("int").alias("hour")).agg(F.count("*").alias("n"), F.sum("cross").cast("long").alias("n_cross"))
       .coalesce(1).write.mode("overwrite").parquet(f"{DELTAS}/batch_id={bid}"))


w = pairs.writeStream.foreachBatch(sink).option("checkpointLocation", CKPT)
t0 = time.time()
if a.trigger == "available":
    q = w.trigger(availableNow=True).start(); q.awaitTermination()
else:
    q = w.trigger(processingTime=a.trigger).start()
    while q.isActive and time.time() - t0 < a.timeout_s:
        time.sleep(1)
        if a.expect and sum(p.numInputRows for p in q.recentProgress) >= a.expect: break
    q.processAllAvailable(); q.stop()
wall = time.time() - t0

prog = [json.loads(p.json) for p in q.recentProgress]
nz = [p for p in prog if p["numInputRows"] > 0]
ms = sorted(p["durationMs"]["triggerExecution"] for p in nz)
so = [p["stateOperators"][0] for p in prog if p["stateOperators"]]
d = spark.read.parquet(DELTAS)
tot = d.agg(F.sum("n"), F.sum("n_cross")).first()
keys = d.select("aid_a", "aid_b").distinct().count()
hours = d.select("hour").distinct().count()
R = {"run": a.run, "topic": a.topic, "trigger": a.trigger, "max_offsets_per_trigger": a.max_offsets, "watermark_delay": a.watermark, "wall_s": round(wall, 1),
     "batches_with_data": len(nz), "input_rows": sum(p["numInputRows"] for p in nz),
     "rows_dropped_by_watermark": sum(s.get("numRowsDroppedByWatermark", 0) for s in so),
     "state_rows_last": so[-1]["numRowsTotal"] if so else None, "state_rows_removed": sum(s.get("numRowsRemoved", 0) for s in so),
     "state_custom_metrics_last": so[-1].get("customMetrics") if so else None,
     "batch_ms_median": statistics.median(ms) if ms else None, "batch_ms_p95": ms[min(len(ms) - 1, int(0.95 * len(ms)))] if ms else None,
     "pairs_total": tot[0], "pairs_cross_batch": tot[1], "pairs_within_batch": tot[0] - tot[1], "distinct_keys": keys, "event_hours": hours, "deltas_dir": DELTAS,
     "state_rows_max": max((s["numRowsTotal"] for s in so), default=None), "state_memory_bytes_max": max((s["memoryUsedBytes"] for s in so), default=None),
     "batches": [{"batchId": p["batchId"], "numInputRows": p["numInputRows"], "triggerExecution_ms": p["durationMs"]["triggerExecution"], "durationMs": p["durationMs"],
                  "watermark": p.get("eventTime", {}).get("watermark"), "timestamp": p["timestamp"], "endOffset": p["sources"][0]["endOffset"]} for p in nz]}
json.dump(R, open(a.out, "w"), indent=1)
print(json.dumps({k: v for k, v in R.items() if k not in ("batches", "state_custom_metrics_last")}))
spark.stop()
