import sys, json, time
import polars as pl
from confluent_kafka import Producer
PQ, SPEED, TOPIC, OUT = sys.argv[1], float(sys.argv[2]), sys.argv[3], sys.argv[4]
HOURS = float(sys.argv[5]) if len(sys.argv) > 5 else 1.0
lf = pl.scan_parquet(PQ); t_min = lf.select(pl.col("ts").min()).collect().item()
if len(sys.argv) > 6 and sys.argv[6] == "busiest":
    t_min = int(lf.select((pl.col("ts") // 3600).alias("h")).group_by("h").len().sort(["len", "h"], descending=[True, False]).head(1).collect()["h"][0]) * 3600
ev = lf.filter((pl.col("ts") >= t_min) & (pl.col("ts") < t_min + int(HOURS * 3600))).sort(["ts", "session", "idx"]).collect()
p = Producer({"bootstrap.servers": "localhost:9092", "linger.ms": 5, "batch.num.messages": 10000, "queue.buffering.max.messages": 2_000_000})
n = ev.height; t0 = time.time(); sent = 0; errs = 0
def cb(err, msg):
    global errs
    if err: errs += 1
for s, a, ts, ty, idx in ev.select("session", "aid", "ts", "type", "idx").iter_rows():
    target = t0 + (ts - t_min) / SPEED
    now = time.time()
    if target > now: time.sleep(target - now)
    while True:
        try: p.produce(TOPIC, key=str(s), value=json.dumps({"session": s, "aid": a, "ts": ts, "type": int(ty), "idx": idx}), callback=cb); break
        except BufferError: p.poll(0.01)
    sent += 1
    if sent % 50000 == 0: p.poll(0)
p.flush(); el = time.time() - t0
R = {"window": sys.argv[6] if len(sys.argv) > 6 else "first_hour", "window_start_ts": int(t_min), "speed": SPEED, "hours": HOURS, "events": n, "sessions": ev["session"].n_unique(), "data_span_s": int(ev["ts"].max() - t_min), "wall_s": round(el, 1),
     "produced_events_per_s": round(n / el, 1), "nominal_target_events_per_s": round(n / (HOURS * 3600) * SPEED, 1), "delivery_errors": errs}
json.dump(R, open(OUT, "w"), indent=1); print(json.dumps(R))
