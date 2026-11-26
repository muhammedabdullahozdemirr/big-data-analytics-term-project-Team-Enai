import json, time, argparse
from confluent_kafka import Producer
from slices import load_slice, PQ

ap = argparse.ArgumentParser()
ap.add_argument("--topic", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--speed", type=float, default=100.0)
ap.add_argument("--pq", default=PQ)
ap.add_argument("--start-h", type=float, default=0.0)
ap.add_argument("--hours", type=float, default=1.0)
ap.add_argument("--mod", type=int, default=100)
a = ap.parse_args()

ev, sl = load_slice(a.pq, a.start_h, a.hours, a.mod)
t_min = sl["ts_from"]
p = Producer({"bootstrap.servers": "localhost:9092", "linger.ms": 5, "batch.num.messages": 10000, "queue.buffering.max.messages": 2_000_000})
errs = 0


def cb(err, msg):
    global errs
    if err: errs += 1


t0 = time.time(); sent = 0
for s, aid, ts, ty, idx in ev.select("session", "aid", "ts", "type", "idx").iter_rows():
    if a.speed > 0:
        target = t0 + (ts - t_min) / a.speed
        now = time.time()
        if target > now: time.sleep(target - now)
    while True:
        try: p.produce(a.topic, key=str(s), value=json.dumps({"session": s, "aid": aid, "ts": ts, "type": int(ty), "idx": idx}), callback=cb); break
        except BufferError: p.poll(0.01)
    sent += 1
    if sent % 10000 == 0: p.poll(0)
p.flush(); el = time.time() - t0
R = {"topic": a.topic, "slice": sl, "speed": a.speed, "t_start": round(t0, 3), "t_end": round(t0 + el, 3), "wall_s": round(el, 1), "produced_events_per_s": round(sent / el, 1), "delivery_errors": errs}
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R))
