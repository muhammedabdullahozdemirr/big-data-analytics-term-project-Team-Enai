import os, re, sys, json, time, glob, shutil, signal, argparse, tempfile, subprocess
import polars as pl
from confluent_kafka import Consumer, TopicPartition
from slices import load_slice, PQ
from refresh_top20 import chunk_top, add, norm, lists, SCHEMA
from snapshots import write_snapshot, read_snapshot, list_snapshots
from recs import recommend, popularity
from sliding import pair_counts

ap = argparse.ArgumentParser()
ap.add_argument("--hours", type=float, default=1.0)
ap.add_argument("--mod", type=int, default=20)
ap.add_argument("--speed", type=float, default=100.0)
ap.add_argument("--refresh-min", type=float, default=5.0)
ap.add_argument("--sessions", type=int, nargs="*", default=[])
ap.add_argument("--select", choices=["spread", "fresh-diff"], default="spread")
ap.add_argument("--base", default=os.path.expanduser("~/data/otto/freshness_out/base_counts_20pct.parquet"))
ap.add_argument("--train", default=os.path.expanduser("~/data/otto/local_split/train_sessions.parquet"))
ap.add_argument("--force", action="store_true")
a = ap.parse_args()

HERE = os.path.dirname(os.path.abspath(__file__))
PY, BROKER = sys.executable, "localhost:9092"
TYPE = {0: "click", 1: "cart", 2: "order"}
EV = {"session": pl.Int32, "aid": pl.Int32, "ts": pl.Int32, "type": pl.Int8, "idx": pl.Int16}


def sh(c):
    return subprocess.run(c, shell=True, capture_output=True, text=True).stdout


def topics(*args):
    return subprocess.run(["docker", "exec", "otto-kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BROKER, *args], capture_output=True, text=True)


def pick_sessions(df, bucket_s):
    g = (df.group_by("session").agg(pl.len().alias("n"), pl.col("aid").n_unique().alias("aids"), (pl.col("ts") // bucket_s).n_unique().alias("buckets"))
           .filter((pl.col("aids") >= 4) & (pl.col("n") <= 40)).sort(["buckets", "n", "session"], descending=[True, True, False]))
    return g["session"].head(2).to_list()


def fresh_diff(df, base, cum, max_aid, pop):
    aids = df.select(pl.col("aid").unique().cast(pl.Int32).alias("aid_a"))
    stale = chunk_top(base, pl.DataFrame(schema=SCHEMA), 20, max_aid, 100_000, only=aids)
    changed = cum.select("aid_a").unique().join(aids, on="aid_a", how="semi")
    fresh = pl.concat([stale.join(changed, on="aid_a", how="anti"), chunk_top(base, cum, 20, max_aid, 100_000, only=changed)])
    nb = lambda t: t.select(pl.col("aid_a").alias("aid"), "aid_b", pl.col("count").alias("w"))
    rec = lambda t: recommend(df, nb(t), pop).with_columns(pl.col("labels").str.split(" "))
    return (rec(fresh).join(rec(stale), on="session", suffix="_stale")
            .select("session", pl.col("labels").list.set_difference(pl.col("labels_stale")).list.len().alias("diff"))
            .join(df.group_by("session").agg(pl.len().alias("n")), on="session").sort(["diff", "n", "session"], descending=[True, True, False]))


class Serving:
    def __init__(self, base, max_aid, snap_dir, pop):
        self.base, self.max_aid, self.snap_dir, self.pop, self.cache = base, max_aid, snap_dir, pop, {}

    def base_lists(self, aids):
        miss = [x for x in aids if x not in self.cache]
        if miss:
            t = chunk_top(self.base, pl.DataFrame(schema=SCHEMA), 20, self.max_aid, 100_000, only=pl.DataFrame({"aid_a": miss}, schema={"aid_a": pl.Int32}))
            for x in miss: self.cache[x] = t.filter(pl.col("aid_a") == x)
        return pl.concat([self.cache[x] for x in aids]) if aids else pl.DataFrame(schema={**SCHEMA, "rank": pl.Int8})

    def neighbours(self, aids, fresh=True):
        times = list_snapshots(self.snap_dir) if fresh and os.path.isdir(self.snap_dir) else []
        snap = read_snapshot(self.snap_dir, times[-1]).filter(pl.col("aid_a").is_in(aids)) if times else None
        have = set(snap["aid_a"].to_list()) if snap is not None else set()
        parts = [self.base_lists([x for x in aids if x not in have]).select("aid_a", "aid_b", "count")]
        if snap is not None: parts.append(snap.select(pl.col("aid_a").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("count").cast(pl.Int64)))
        return pl.concat(parts).select(pl.col("aid_a").alias("aid"), "aid_b", pl.col("count").alias("w")), (times[-1] if times else None), len(have)

    def serve(self, events, fresh=True):
        aids = events["aid"].unique().to_list()
        nb, t_k, n_fresh = self.neighbours(aids, fresh)
        rec = [int(x) for x in recommend(events, nb, self.pop)["labels"][0].split()]
        return rec, t_k, n_fresh, nb


def nb_lists(nb):
    return {r["aid"]: r["aid_b"] for r in nb.sort(["aid", "w", "aid_b"], descending=[False, True, False]).group_by("aid", maintain_order=True).agg("aid_b").iter_rows(named=True)}


def clock(ts, t0):
    return "%02d:%02d" % ((ts - t0) // 3600, (ts - t0) % 3600 // 60)


def show(sid, events, srv, prev, t0, title):
    rec, t_k, n_fresh, nb = srv.serve(events)
    stale, _, _, nb0 = srv.serve(events, fresh=False)
    new, old = nb_lists(nb), nb_lists(nb0)
    moved = [x for x in new if new[x] != old.get(x)]
    entered = {x: [b for b in new[x] if b not in old.get(x, [])] for x in moved}
    ex = next((x for x in moved if entered[x]), None)
    last = events.sort(["ts", "idx"]).tail(5)
    print(f"\n  {title} | oturum {sid} | {events.height} event")
    print("    son event'ler : " + "  ".join(f"{clock(r['ts'], t0)} {TYPE[r['type']]} {r['aid']}" for r in last.iter_rows(named=True)))
    print("    top-20 öneri  : " + " ".join(("*" if prev is not None and x not in prev else "") + str(x) for x in rec))
    src = f"snapshot t={clock(t_k - 1, t0)}, {n_fresh} ürünün listesi stream'den taze" if t_k else "baz matris (henüz snapshot yok)"
    print(f"    kaynak        : {src}")
    if t_k: print(f"    matris etkisi : oturumdaki {len(new)} üründen {len(moved)} tanesinin top-20 komşu listesi stream ile değişti"
                  + (f" (ör. ürün {ex}: listeye giren komşular {' '.join(map(str, entered[ex][:5]))})" if ex is not None else ""))
    if prev is not None: print(f"    önceki öneriye göre {len(set(rec) - set(prev))} yeni ürün (* ile işaretli); aynı event'lerle bayat baz matris {len(set(rec) - set(stale))} üründe farklı öneri verirdi")
    return rec


def main():
    free = int(re.search(r"(\d+)%", sh("memory_pressure | tail -1")).group(1))
    swap = float(re.search(r"used = ([\d.]+)M", sh("sysctl -n vm.swapusage")).group(1))
    print(f"makine: boş bellek %{free}, swap {swap:.0f} MB")
    if free < 25 and not a.force: sys.exit("boş bellek az; başka ağır iş bitince tekrar dene (ya da --force)")

    df, sl = load_slice(PQ, 0.0, a.hours, a.mod)
    t0, bucket = sl["ts_from"], int(a.refresh_min * 60)
    base = pl.scan_parquet(a.base)
    max_aid = base.select(pl.col("aid_a").max()).collect().item()
    pop = popularity(pl.scan_parquet(a.train).select("aid"))
    watch = a.sessions or pick_sessions(df, bucket)
    if a.select == "fresh-diff" and not a.sessions:
        off = norm(pair_counts(df).rename({"n": "count"}))
        d = fresh_diff(df, base, off, max_aid, pop).filter(pl.col("diff") > 0)
        if d.height:
            watch = d["session"].head(2).to_list()
            print("NOT: bu oturumlar taze/bayat farkın en büyük olduğu oturumlar arasından seçildi; genel etki için Recall@20 sonuçlarına bakınız")
        else:
            print(f"NOT: bu dilimde ({a.hours:g} saat) taze ve bayat matrisin önerisi hiçbir oturumda ayrışmıyor; varsayılan seçim kullanılıyor (daha uzun dilim için --hours 6 --speed 200)")
    tmp = tempfile.mkdtemp(prefix="otto_demo_")
    topic = f"otto_demo_{int(time.time())}"
    snap_dir, deltas = os.path.join(tmp, "snapshots"), os.path.join(tmp, "run", "deltas")
    procs = []
    print(f"dilim: ilk {a.hours:g} saat, %{a.mod} örneklem, {sl['events']} event, {sl['sessions']} oturum; hız {a.speed:g}x; top-20 yenileme her {a.refresh_min:g} simüle dakikada")
    print(f"izlenen oturumlar: {watch}")
    try:
        assert topics("--create", "--topic", topic, "--partitions", "4", "--replication-factor", "1").returncode == 0, "Kafka topic oluşturulamadı (otto-kafka çalışıyor mu?)"
        log = open(os.path.join(tmp, "stream.log"), "w")
        st = subprocess.Popen([PY, os.path.join(HERE, "stream_job.py"), "--topic", topic, "--run", "run", "--root", tmp, "--out", os.path.join(tmp, "stream.json"),
                               "--expect", str(sl["events"]), "--trigger", "2 seconds", "--driver-mem", "2g", "--cores", "2", "--timeout-s", str(a.hours * 3600 / a.speed * 2 + 180)],
                              stdout=log, stderr=log, start_new_session=True)
        procs.append(st)
        print("stream job başlatılıyor (Spark Structured Streaming, durumlu operatör)...")
        srv = Serving(base, max_aid, snap_dir, pop)
        while not os.path.exists(os.path.join(tmp, "run", "checkpoint", "metadata")):
            assert st.poll() is None, "stream başlamadı, bkz. " + log.name
            time.sleep(0.5)
        cons = Consumer({"bootstrap.servers": BROKER, "group.id": topic, "enable.auto.commit": False})
        cons.assign([TopicPartition(topic, p, 0) for p in range(4)])
        pr = subprocess.Popen([PY, os.path.join(HERE, "producer.py"), "--topic", topic, "--out", os.path.join(tmp, "producer.json"), "--speed", str(a.speed),
                               "--hours", str(a.hours), "--mod", str(a.mod)], stdout=log, stderr=log)
        procs.append(pr)
        print(f"producer başladı: event'ler Kafka'ya {a.speed:g}x hızda akıyor\n")

        seen = {s: [] for s in watch}; shown = {s: 0 for s in watch}; prev = {s: None for s in watch}; first = {}
        done, cum, top = set(), pl.DataFrame(schema=SCHEMA), pl.DataFrame(schema={**SCHEMA, "rank": pl.Int8})
        max_ts, n_snap, last_t_k = t0, 0, 0
        pos = {p: 0 for p in range(4)}

        def drain():
            nonlocal max_ts
            end = {p: cons.get_watermark_offsets(TopicPartition(topic, p))[1] for p in range(4)}
            while any(pos[p] < end[p] for p in end):
                for m in cons.consume(5000, timeout=1.0):
                    pos[m.partition()] = m.offset() + 1
                    e = json.loads(m.value()); max_ts = max(max_ts, e["ts"])
                    if e["session"] in seen: seen[e["session"]].append(e)

        def events(s):
            return pl.DataFrame(seen[s], schema=EV)

        def refresh():
            nonlocal cum, top, n_snap, last_t_k
            new = sorted(set(d for d in glob.glob(os.path.join(deltas, "batch_id=*")) if os.path.exists(os.path.join(d, "_SUCCESS"))) - done)
            drain()
            for s in watch:
                if seen[s] and prev[s] is None:
                    prev[s] = first[s] = show(s, events(s), srv, None, t0, f"[{clock(max_ts, t0)}] İLK ÖNERİ"); shown[s] = len(seen[s])
            files = [f for d in new for f in glob.glob(os.path.join(d, "*.parquet"))]
            done.update(new)
            if not files or max_ts + 1 <= last_t_k: return
            d = norm(pl.read_parquet(files).group_by("aid_a", "aid_b").agg(pl.col("n").sum().alias("count")))
            if d.height == 0: return
            cum = add(cum, d)
            changed = d.select("aid_a").unique()
            fresh = chunk_top(base, cum, 20, max_aid, 100_000, only=changed)
            old = top.join(changed, on="aid_a", how="semi")
            j = lists(fresh).join(lists(old).rename({"aid_b": "old"}), on="aid_a", how="left")
            moved = j.filter(pl.col("old").is_null() | (pl.col("aid_b") != pl.col("old"))).height
            top = pl.concat([top.join(changed, on="aid_a", how="anti"), fresh])
            last_t_k = max_ts + 1; n_snap += 1
            write_snapshot(top, snap_dir, last_t_k, max_t_avail=max_ts)
            print(f"\n[{clock(max_ts, t0)}] snapshot #{n_snap}: +{int(d['count'].sum())} çift, {changed.height} ürünün top-20 listesi yeniden hesaplandı ({moved} liste değişti)")
            for s in watch:
                if len(seen[s]) > shown[s]:
                    prev[s] = show(s, events(s), srv, prev[s], t0, f"[{clock(max_ts, t0)}] +{len(seen[s]) - shown[s]} YENİ EVENT"); shown[s] = len(seen[s])

        tick = bucket / a.speed
        while st.poll() is None:
            time.sleep(tick); refresh()
        assert st.returncode == 0, "stream hata verdi, bkz. " + log.name
        refresh()
        S = json.load(open(os.path.join(tmp, "stream.json")))
        print(f"\n=== ÖZET ===\nstream: {S['input_rows']} event, {S['batches_with_data']} micro-batch, {S['pairs_total']} çift; {n_snap} snapshot yazıldı")
        for s in watch:
            if not seen[s]: continue
            rec = srv.serve(events(s))[0]; stale = srv.serve(events(s), fresh=False)[0]
            print(f"oturum {s}: {len(seen[s])} event; ilk öneriden bu yana {len(set(rec) - set(first[s]))}/20 ürün değişti; taze ve bayat matris {len(set(rec) - set(stale))} üründe ayrışıyor")
        if a.select == "fresh-diff":
            d = fresh_diff(df, base, cum, max_aid, pop)
            print(f"dilimdeki {d.height} oturumun {d.filter(pl.col('diff') > 0).height} tanesinde taze ve bayat matrisin top-20 önerisi farklı (stream'in ürettiği sayımlarla, dilimin sonunda)")
            print("NOT: izlenen oturumlar taze/bayat farkın en büyük olduğu oturumlar arasından seçildi; genel etki için Recall@20 sonuçlarına bakınız")
        cons.close()
    finally:
        for p in procs:
            if p.poll() is None:
                try: os.killpg(p.pid, signal.SIGKILL) if p is procs[0] else p.kill()
                except ProcessLookupError: pass
        topics("--delete", "--topic", topic)
        shutil.rmtree(tmp, ignore_errors=True)
        print(f"temizlendi: Kafka topic {topic}, geçici klasör {tmp}")


if __name__ == "__main__":
    main()
