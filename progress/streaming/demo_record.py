import os, sys, json, time, glob, shutil, signal, argparse, tempfile, subprocess
import polars as pl
from slices import load_slice, PQ
from refresh_top20 import chunk_top, add, norm, SCHEMA
from recs import recommend, popularity
from sliding import pair_counts

DEFAULT_SESSION = 11108613  # first row of `python3 demo_record.py --select` (first 3 hours, 20% sample): most new items in the 10 recommendations
HERE = os.path.dirname(os.path.abspath(__file__))
BROKER, N_SHOW = "localhost:9092", 10
TTY = sys.stdout.isatty()
EMPTY = pl.DataFrame(schema=SCHEMA)


def c(code, s):
    return f"\033[{code}m{s}\033[0m" if TTY else s


def topics(*args):
    return subprocess.run(["docker", "exec", "otto-kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BROKER, *args], capture_output=True, text=True)


def frame(lines):
    if TTY: sys.stdout.write("\033[H\033[2J" + "\n".join(lines) + "\n")
    else: sys.stdout.write("-" * 72 + "\n" + "\n".join(lines) + "\n")
    sys.stdout.flush()


def nb_of(top):
    return top.select(pl.col("aid_a").alias("aid"), "aid_b", pl.col("count").alias("w"))


def recs10(events, top, pop):
    r = recommend(events, nb_of(top), pop)
    return {s: [int(x) for x in l.split()[:N_SHOW]] for s, l in r.iter_rows()}


def only(aids):
    return pl.DataFrame({"aid_a": sorted(aids)}, schema={"aid_a": pl.Int32})


def select(df, base, max_aid, pop):
    """Rank sessions by how many of their 10 recommendations differ between the static matrix and the matrix refreshed with the whole slice."""
    cum = norm(pair_counts(df).rename({"n": "count"}))
    aids = df.select(pl.col("aid").unique().cast(pl.Int32).alias("aid_a"))
    stale = chunk_top(base, EMPTY, 20, max_aid, 100_000, only=aids)
    ch = cum.select("aid_a").unique().join(aids, on="aid_a", how="semi")
    fresh = pl.concat([stale.join(ch, on="aid_a", how="anti"), chunk_top(base, cum, 20, max_aid, 100_000, only=ch)])
    a, b = recs10(df, stale, pop), recs10(df, fresh, pop)
    g = {s: (n, u, t) for s, n, u, t in df.group_by("session").agg(pl.len(), pl.col("aid").n_unique(), pl.col("ts").max()).iter_rows()}
    rows = [{"session": s, "new_in_top10": len(set(b[s]) - set(a[s])), "positions_changed": sum(x != y for x, y in zip(a[s], b[s])), "events": g[s][0], "items": g[s][1], "last_ts": g[s][2]}
            for s in a]
    rows.sort(key=lambda r: (-r["new_in_top10"], -r["positions_changed"], r["last_ts"], r["session"]))
    return rows


def table(static, cur, hist, show_cur):
    out = ["", c("1", f"   {'#':>2}    {'STATİK MATRİS':<16}" + (f"{'STREAM İLE GÜNCEL':<20}{'DEĞİŞİM'}" if show_cur else "")), ""]
    for i in range(N_SHOW):
        s = static[i] if i < len(static) else None
        st = f"{s}{' ◦' if s in hist else ''}" if s is not None else "-"
        gone = show_cur and s is not None and s not in cur
        line = f"   {i + 1:>2}    " + (c("2", f"{st:<16}") if gone else f"{st:<16}")
        if show_cur:
            x = cur[i] if i < len(cur) else None
            xt = f"{x}{' ◦' if x in hist else ''}" if x is not None else "-"
            if x is None or x == s: line += f"{xt:<20}"
            elif x not in static: line += c("1;32", f"{xt:<20}") + c("1;32", "● YENİ")
            else:
                k = static.index(x) - i
                line += c("1;33", f"{xt:<20}") + c("1;33", f"▲ {k} sıra yükseldi" if k > 0 else f"▼ {-k} sıra düştü")
        out.append(line)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=float, default=3.0)
    ap.add_argument("--speed", type=float, default=180.0)
    ap.add_argument("--mod", type=int, default=20)
    ap.add_argument("--session", type=int, default=DEFAULT_SESSION)
    ap.add_argument("--select", action="store_true", help="print the candidate ranking and exit (no Kafka needed)")
    ap.add_argument("--hold-s", type=float, default=6.0)
    ap.add_argument("--base", default=os.path.expanduser("~/data/otto/freshness_out/base_counts_20pct.parquet"))
    ap.add_argument("--train", default=os.path.expanduser("~/data/otto/local_split/train_sessions.parquet"))
    ap.add_argument("--log", default=os.path.expanduser("~/data/otto/streaming/demo_record.log"))
    a = ap.parse_args()

    if TTY: sys.stdout.write("\033[?25l")
    frame(["", c("1", "   OTTO  ·  co-visitation önerileri"), "", "   Hazırlanıyor: veri dilimi ve statik matris okunuyor…"])
    df, sl = load_slice(PQ, 0.0, a.hours, a.mod)
    t0 = sl["ts_from"]
    base = pl.scan_parquet(a.base)
    max_aid = base.select(pl.col("aid_a").max()).collect().item()
    pop = popularity(pl.scan_parquet(a.train).select("aid"))
    if a.select or a.session is None:
        rows = select(df, base, max_aid, pop)
        if a.select:
            print(json.dumps({"slice": sl, "sessions": len(rows), "sessions_with_new_item_in_top10": sum(r["new_in_top10"] > 0 for r in rows), "top": rows[:15]}, indent=1)); return
        a.session = rows[0]["session"]
    ev = df.filter(pl.col("session") == a.session)
    assert ev.height, f"oturum {a.session} bu dilimde yok"
    hist = set(ev["aid"].to_list()); mine = only(hist)
    static_top = chunk_top(base, EMPTY, 20, max_aid, 100_000, only=mine)
    static = recs10(ev, static_top, pop)[a.session]
    head = ["", c("1", "   OTTO  ·  statik matris  →  stream ile güncellenen matris"), "",
            f"   Oturum {a.session}   ·   geçmişi sabit: {ev.height} olay, {len(hist)} ürün   (◦ = oturumun kendi ürünü)",
            f"   {N_SHOW} öneri: recs.recommend listesinin ilk {N_SHOW} ürünü",
            c("2", "   Bu oturum, yenilenen matris önerilerini değiştirdiği için seçildi (örnek amaçlı)")]
    frame(head + table(static, static, hist, False) + ["", "   Spark Structured Streaming başlatılıyor…"])

    tmp = tempfile.mkdtemp(prefix="demo_rec_")
    topic = f"demo_rec_{int(time.time())}"
    deltas = os.path.join(tmp, "run", "deltas")
    log = open(a.log, "w"); procs = []; cons = None
    try:
        assert topics("--create", "--topic", topic, "--partitions", "4", "--replication-factor", "1").returncode == 0, "Kafka topic oluşturulamadı (otto-kafka çalışıyor mu?)"
        st = subprocess.Popen([sys.executable, os.path.join(HERE, "stream_job.py"), "--topic", topic, "--run", "run", "--root", tmp, "--out", os.path.join(tmp, "stream.json"),
                               "--expect", str(sl["events"]), "--trigger", "5 seconds", "--driver-mem", "2g", "--cores", "4", "--timeout-s", str(a.hours * 3600 / a.speed * 3 + 240)],
                              stdout=log, stderr=log, start_new_session=True)
        procs.append(st)
        while not os.path.exists(os.path.join(tmp, "run", "checkpoint", "metadata")):
            assert st.poll() is None, "stream başlamadı, bkz. " + a.log
            time.sleep(0.3)
        from confluent_kafka import Consumer, TopicPartition
        cons = Consumer({"bootstrap.servers": BROKER, "group.id": topic, "enable.auto.commit": False})
        cons.assign([TopicPartition(topic, p, 0) for p in range(4)])
        pr = subprocess.Popen([sys.executable, os.path.join(HERE, "producer.py"), "--topic", topic, "--out", os.path.join(tmp, "producer.json"), "--speed", str(a.speed),
                               "--hours", str(a.hours), "--mod", str(a.mod)], stdout=log, stderr=log)
        procs.append(pr)
        frame(head + table(static, static, hist, False) + ["", f"   Olaylar Kafka'ya akıyor ({a.speed:g}× hız)… ilk micro-batch bekleniyor"])

        cum, cur_top, cur = EMPTY, static_top, static
        nxt = n_upd = n_ev = 0; max_ts = t0; last_change = None
        pos = {p: 0 for p in range(4)}

        def drain():
            nonlocal n_ev, max_ts
            end = {p: cons.get_watermark_offsets(TopicPartition(topic, p), cached=False)[1] for p in range(4)}
            while any(pos[p] < end[p] for p in end):
                for m in cons.consume(10000, timeout=1.0):
                    pos[m.partition()] = m.offset() + 1; n_ev += 1
                    max_ts = max(max_ts, json.loads(m.value())["ts"])

        def draw(status):
            sim = max_ts - t0
            top = [f"   simüle saat {sim // 3600:02d}:{sim % 3600 // 60:02d} / {int(a.hours):02d}:00   ·   matris güncellemesi #{n_upd}",
                   f"   Kafka'dan gelen olay: {n_ev:,} / {sl['events']:,}"]
            diff = len(set(cur) - set(static)); moved = sum(x != y for x, y in zip(cur, static))
            foot = ["", c("1", f"   {N_SHOW} önerinin {diff} tanesi yeni, {moved} sıra statik matristen farklı") if moved else "   Henüz fark yok: öneriler statik matrisle aynı",
                    c("2", f"   {status}")]
            frame(head + [""] + top + table(static, cur, hist, True) + foot)

        def step():
            nonlocal cum, cur_top, cur, nxt, n_upd, last_change
            did = False
            while os.path.exists(os.path.join(deltas, f"batch_id={nxt}", "_SUCCESS")):
                files = glob.glob(os.path.join(deltas, f"batch_id={nxt}", "*.parquet")); nxt += 1
                d = norm(pl.read_parquet(files).group_by("aid_a", "aid_b").agg(pl.col("n").sum().alias("count"))) if files else EMPTY
                if d.height == 0: continue
                cum = add(cum, d)
                ch = d.select("aid_a").unique()
                fresh = chunk_top(base, cum, 20, max_aid, 100_000, only=ch)
                n_upd += 1; did = True
                hit = fresh.join(mine, on="aid_a", how="semi")
                if hit.height:
                    cur_top = pl.concat([cur_top.join(hit.select("aid_a").unique(), on="aid_a", how="anti"), hit])
                    new = recs10(ev, cur_top, pop)[a.session]
                    if new != cur: cur, last_change = new, n_upd
                drain()
                draw(f"son micro-batch: +{int(d['count'].sum()):,} çift, {ch.height:,} ürünün top-20 listesi yeniden hesaplandı")
            return did

        while st.poll() is None:
            if not step(): time.sleep(0.2)
        assert st.returncode == 0, "stream hata verdi, bkz. " + a.log
        step(); drain()
        S = json.load(open(os.path.join(tmp, "stream.json")))
        draw(f"Akış bitti: {S['input_rows']:,} olay, {S['batches_with_data']} micro-batch, {S['pairs_total']:,} çift"
             + (f"; öneri en son #{last_change}. güncellemede değişti" if last_change else ""))
        print(c("2", "   Not: tek oturumluk örnek; genel etki için Recall@20 sonuçlarına bakınız."))
        time.sleep(a.hold_s if TTY else 0)
    finally:
        for p in procs:
            if p.poll() is None:
                try: os.killpg(p.pid, signal.SIGKILL) if p is procs[0] else p.kill()
                except ProcessLookupError: pass
        if cons is not None: cons.close()
        topics("--delete", "--topic", topic)
        shutil.rmtree(tmp, ignore_errors=True)
        log.write(f"\ncleaned: topic {topic}, temp dir {tmp}\n"); log.close()
        if TTY: sys.stdout.write("\033[?25h")
        print(c("2", f"   temizlendi: Kafka topic {topic} ve geçici dosyalar silindi"))


if __name__ == "__main__":
    main()
