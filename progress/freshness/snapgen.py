import json
import polars as pl
from sliding import sliding_pairs
from snapshots import rank_top

T0, WEEK, STEP = 1661119200, 7 * 86400, 250_000
KEY = ["aid_a", "aid_b"]


def n_snapshots(interval):
    return -(-WEEK // interval) if interval else 1


def iter_snapshots(split, base_path, base_stats_path, interval, pct, n_snap=None, alpha=1):
    """Yield snapshots S_k at t_k = T0 + k * interval as dicts: t_k, max_t_avail, top, new_raw_pairs, touched_items.

    S_k = base counts + alpha * sliding pairs of the sampled test-week sessions with t_avail < t_k (alpha: positive int).
    Only items that got new pairs in [t_k - interval, t_k) are re-ranked: their top-20 can only contain
    base top-20 rows or pairs that received test-week counts.
    """
    assert isinstance(alpha, int) and alpha >= 1
    bs = json.load(open(base_stats_path))
    assert bs["sample"] == f"session % 100 < {pct}" and bs["max_t_avail"] < T0
    base = pl.scan_parquet(base_path)
    hi = base.select(pl.col("aid_a").max()).collect().item() + 1
    top = pl.concat([rank_top(base.filter((pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + STEP)).collect()) for lo in range(0, hi, STEP)])
    s0, max_ta = top, bs["max_t_avail"]
    yield {"t_k": T0, "max_t_avail": max_ta, "top": top, "new_raw_pairs": 0, "touched_items": 0}
    n_snap = n_snap or n_snapshots(interval)
    if n_snap == 1:
        return
    ev = pl.scan_parquet(f"{split}/test_sessions_full.parquet").filter((pl.col("session") % 100) < pct).collect()
    delta = (sliding_pairs(ev).select(*KEY, "t_avail", ((pl.col("t_avail") - T0) // interval + 1).alias("k"))
             .filter(pl.col("k") < n_snap).group_by("k", *KEY).agg(pl.len().cast(pl.Int64).alias("n"), pl.col("t_avail").max()).collect())
    assert delta["t_avail"].min() >= T0
    base_for = base.join(delta.select(KEY).unique().lazy(), on=KEY, how="inner").collect(engine="streaming")
    cum = pl.DataFrame(schema={"aid_a": pl.Int32, "aid_b": pl.Int32, "n": pl.Int64})
    parts = delta.partition_by("k", as_dict=True)
    del delta
    for k in range(1, n_snap):
        t_k = T0 + k * interval
        dk = parts.pop((k,), None)
        raw = touched_n = 0
        if dk is not None:
            assert dk["t_avail"].min() >= t_k - interval and dk["t_avail"].max() < t_k
            cum = pl.concat([cum, dk.select(*KEY, "n")]).group_by(KEY).agg(pl.col("n").sum())
            touched = dk.select("aid_a").unique()
            cand = (cum.join(touched, on="aid_a", how="semi").join(base_for, on=KEY, how="left")
                       .select(*KEY, (alpha * pl.col("n") + pl.col("count").fill_null(0)).alias("count")))
            old = s0.join(touched, on="aid_a", how="semi").join(cand, on=KEY, how="anti").select(*KEY, "count")
            top = pl.concat([top.join(touched, on="aid_a", how="anti"), rank_top(pl.concat([cand, old]))])
            max_ta = max(max_ta, dk["t_avail"].max())
            raw, touched_n = int(dk["n"].sum()), touched.height
        yield {"t_k": t_k, "max_t_avail": max_ta, "top": top, "new_raw_pairs": raw, "touched_items": touched_n}
