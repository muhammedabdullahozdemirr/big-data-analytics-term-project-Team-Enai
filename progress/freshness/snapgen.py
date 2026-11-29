import json, os, shutil
import polars as pl
from sliding import sliding_pairs
from snapshots import rank_top

T0, WEEK, STEP, TEST_BUCKETS = 1661119200, 7 * 86400, 50_000, 10
KEY = ["aid_a", "aid_b"]
TMP = os.path.expanduser("~/data/otto/freshness_tmp")


def n_snapshots(interval):
    return -(-WEEK // interval) if interval else 1


def _in(lo):
    return (pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + STEP)


def _write_deltas(split, pct, interval, n_snap, tmp, weight=None):
    """Write tmp/k<k>.parquet (aid_a, aid_b, n): sliding pairs first visible in snapshot k. Returns {k: max t_avail}.

    n is the pair count, or the sum of weight (an integer expression over sliding.PAIR_COLS) when given.
    """
    w = pl.lit(1) if weight is None else weight
    test = pl.scan_parquet(f"{split}/test_sessions_full.parquet").filter((pl.col("session") % 100) < pct)
    for b in range(TEST_BUCKETS):
        ev = test.filter((pl.col("session") // 100) % TEST_BUCKETS == b).collect()
        d = (sliding_pairs(ev).select(*KEY, "t_avail", ((pl.col("t_avail") - T0) // interval + 1).alias("k"), w.cast(pl.Int64).alias("w"))
             .filter(pl.col("k") < n_snap).group_by("k", *KEY).agg(pl.col("w").sum().alias("n"), pl.col("t_avail").max()).collect())
        for (k,), part in d.partition_by("k", as_dict=True, include_key=False).items():
            os.makedirs(f"{tmp}/raw/{k}", exist_ok=True)
            part.write_parquet(f"{tmp}/raw/{k}/b{b}.parquet")
    max_ta = {}
    for k in sorted(int(x) for x in os.listdir(f"{tmp}/raw")) if os.path.isdir(f"{tmp}/raw") else []:
        d = pl.read_parquet(f"{tmp}/raw/{k}/*.parquet").group_by(KEY).agg(pl.col("n").sum(), pl.col("t_avail").max())
        t_k = T0 + k * interval
        assert d["t_avail"].min() >= t_k - interval and d["t_avail"].max() < t_k
        max_ta[k] = int(d["t_avail"].max())
        d.select(*KEY, "n").write_parquet(f"{tmp}/k{k}.parquet")
    shutil.rmtree(f"{tmp}/raw", ignore_errors=True)
    return max_ta


def iter_snapshots(split, base_path, base_stats_path, interval, pct, n_snap=None, alpha=1, tmp=None, weight=None):
    """Yield snapshots S_k at t_k = T0 + k * interval as dicts: t_k, max_t_avail, top, new_raw_pairs, touched_items.

    S_k = base counts + alpha * sliding pairs of the sampled test-week sessions with t_avail < t_k (alpha: positive int).
    weight: integer expression over sliding.PAIR_COLS; test-week pairs are summed with it (the base file must hold the same weight).
    Only items that got new pairs in [t_k - interval, t_k) are re-ranked: their top-20 can only contain
    base top-20 rows or pairs that received test-week counts.
    Test-week pairs are staged per snapshot under tmp and removed at the end; state is kept per aid_a range of STEP.
    """
    assert isinstance(alpha, int) and alpha >= 1
    bs = json.load(open(base_stats_path))
    assert bs["sample"] == f"session % 100 < {pct}" and bs["max_t_avail"] < T0
    n_snap = n_snap or n_snapshots(interval)
    tmp = tmp or f"{TMP}/deltas_{os.getpid()}"
    shutil.rmtree(tmp, ignore_errors=True)
    try:
        delta_ta = _write_deltas(split, pct, interval, n_snap, tmp, weight) if n_snap > 1 else {}
        keys = pl.scan_parquet(f"{tmp}/k*.parquet").select(KEY) if delta_ta else None
        base = pl.scan_parquet(base_path)
        hi = base.select(pl.col("aid_a").max()).collect().item() + 1
        tops, base_for = [], {}
        for lo in range(0, hi, STEP):
            c = base.filter(_in(lo)).collect()
            tops.append(rank_top(c))
            if keys is not None:
                bf = c.join(keys.filter(_in(lo)).unique().collect(), on=KEY, how="inner")
                if bf.height:
                    base_for[lo // STEP] = bf.with_columns(pl.col("count").cast(pl.Int64))
        del c
        top = pl.concat(tops); del tops
        max_ta = bs["max_t_avail"]
        yield {"t_k": T0, "max_t_avail": max_ta, "top": top, "new_raw_pairs": 0, "touched_items": 0}
        s0 = {s: d for (s,), d in top.with_columns((pl.col("aid_a") // STEP).alias("s")).partition_by("s", as_dict=True, include_key=False).items()} if delta_ta else {}
        cum = {}
        for k in range(1, n_snap):
            raw = touched_n = 0
            if k in delta_ta:
                dk = pl.read_parquet(f"{tmp}/k{k}.parquet")
                touched = dk.select("aid_a").unique()
                new = []
                for (s,), d in dk.with_columns((pl.col("aid_a") // STEP).alias("s")).partition_by("s", as_dict=True, include_key=False).items():
                    t = d.select("aid_a").unique()
                    c = cum.get(s)
                    if c is None:
                        upd = d
                    else:
                        upd = pl.concat([c.join(t, on="aid_a", how="semi"), d]).group_by(KEY).agg(pl.col("n").sum())
                        d = pl.concat([c.join(t, on="aid_a", how="anti"), upd])
                    cum[s] = d
                    if s in base_for:
                        cand = upd.join(base_for[s], on=KEY, how="left").select(*KEY, (alpha * pl.col("n") + pl.col("count").fill_null(0)).alias("count"))
                    else:
                        cand = upd.select(*KEY, (alpha * pl.col("n")).alias("count"))
                    if s in s0:
                        cand = pl.concat([cand, s0[s].join(t, on="aid_a", how="semi").join(cand, on=KEY, how="anti").select(*KEY, "count")])
                    new.append(rank_top(cand))
                top = pl.concat([top.join(touched, on="aid_a", how="anti"), *new])
                max_ta = max(max_ta, delta_ta[k])
                raw, touched_n = int(dk["n"].sum()), touched.height
                del new, dk
            yield {"t_k": T0 + k * interval, "max_t_avail": max_ta, "top": top, "new_raw_pairs": raw, "touched_items": touched_n}
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
