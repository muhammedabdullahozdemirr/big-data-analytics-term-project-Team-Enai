import os, sys, json, time, shutil, argparse
import polars as pl

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "recsys", "freshness"))
from snapshots import write_snapshot, read_snapshot, snapshot_info, list_snapshots

KEY = ["aid_a", "aid_b"]
SCHEMA = {"aid_a": pl.Int32, "aid_b": pl.Int32, "count": pl.Int64}
COLS = ["aid_a", "aid_b", "count", "rank"]


def norm(x):
    return x.select([pl.col(c).cast(t) for c, t in SCHEMA.items()])


def top_k(counts, k=20):
    return (counts.sort(["aid_a", "count", "aid_b"], descending=[False, True, False]).group_by("aid_a", maintain_order=True).head(k)
            .with_columns((pl.int_range(pl.len()).over("aid_a") + 1).cast(pl.Int8).alias("rank")).select(COLS))


def add(a, b):
    return pl.concat([a, b]).group_by(KEY).agg(pl.col("count").sum())


def canon(top):
    return top.select(COLS).sort(["aid_a", "rank"])


def lists(top):
    return canon(top).group_by("aid_a", maintain_order=True).agg(pl.col("aid_b"))


def in_range(lo, hi):
    return (pl.col("aid_a") >= lo) & (pl.col("aid_a") < hi)


def chunk_top(base, cum, k, max_aid, step, only=None):
    out = [pl.DataFrame(schema={**SCHEMA, "rank": pl.Int8})]
    for lo in range(0, max_aid + 1, step):
        f = in_range(lo, lo + step)
        if only is not None:
            ids = only.filter(f)["aid_a"].to_list()
            if not ids: continue
            f = f & pl.col("aid_a").is_in(ids)
        out.append(top_k(add(norm(base.filter(f)).collect(), cum.filter(f)), k))
    return pl.concat(out)


def run_refresh(base, deltas, k=20, step=100_000, on_snapshot=None):
    max_aid = max(base.select(pl.col("aid_a").max()).collect().item() or 0, deltas["aid_a"].max() or 0)
    cum = pl.DataFrame(schema=SCHEMA)
    top = chunk_top(base, cum, k, max_aid, step)
    if on_snapshot: on_snapshot(None, top)
    stats = []
    for h in sorted(deltas["hour"].unique().to_list()):
        t0 = time.time()
        d = norm(deltas.filter(pl.col("hour") == h).group_by(KEY).agg(pl.col("count").sum()))
        cum = add(cum, d)
        changed = d.select("aid_a").unique()
        new = chunk_top(base, cum, k, max_aid, step, only=changed)
        old = top.join(changed, on="aid_a", how="semi")
        j = lists(new).join(lists(old).rename({"aid_b": "old"}), on="aid_a", how="left")
        moved = j.filter(pl.col("old").is_null() | (pl.col("aid_b") != pl.col("old"))).height
        top = pl.concat([top.join(changed, on="aid_a", how="anti"), new])
        t1 = time.time()
        if on_snapshot: on_snapshot(int(h), top)
        stats.append({"hour": int(h), "delta_pairs": int(d["count"].sum()), "delta_keys": d.height, "items_recomputed": changed.height,
                      "lists_changed": moved, "top_rows": top.height, "items_with_list": top["aid_a"].n_unique(),
                      "refresh_s": round(t1 - t0, 3), "snapshot_write_s": round(time.time() - t1, 3)})
    return top, cum, stats, max_aid


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--run", required=True)
    ap.add_argument("--snap-dir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--k", type=int, default=20)
    ap.add_argument("--step", type=int, default=100_000)
    ap.add_argument("--root", default=os.path.expanduser("~/data/otto/streaming"))
    a = ap.parse_args()
    base = pl.scan_parquet(a.base)
    deltas = (pl.scan_parquet(os.path.join(a.root, a.run, "deltas", "**", "*.parquet")).group_by("hour", "aid_a", "aid_b")
              .agg(pl.col("n").sum().alias("count")).collect())
    h0 = int(deltas["hour"].min())
    shutil.rmtree(a.snap_dir, ignore_errors=True)

    def snap(h, top):
        t_k = h0 * 3600 if h is None else (h + 1) * 3600
        write_snapshot(top, a.snap_dir, t_k, max_t_avail=t_k - 1)

    top, cum, stats, max_aid = run_refresh(base, deltas, a.k, a.step, on_snapshot=snap)
    direct = chunk_top(base, cum, a.k, max_aid, a.step)
    times = list_snapshots(a.snap_dir)
    last = read_snapshot(a.snap_dir, times[-1])
    R = {"base": os.path.basename(a.base), "run": a.run, "k": a.k, "order": "count desc, aid_b asc (same as snapshots.rank_top)", "refreshes": len(stats),
         "delta_pairs_total": int(cum["count"].sum()), "delta_keys_total": cum.height,
         "final_check": {"incremental_rows": top.height, "direct_rows": direct.height, "equal": canon(top).equals(canon(direct))},
         "snapshots": {"dir": a.snap_dir, "count": len(times), "first_t_k": times[0], "last_t_k": times[-1],
                       "max_t_avail": "upper bound t_k - 1 (deltas are bucketed by event hour)", "last_info": snapshot_info(a.snap_dir, times[-1]),
                       "last_read_back_equal": canon(last.cast({"count": pl.Int64, "rank": pl.Int8})).equals(canon(top))},
         "per_refresh": stats}
    json.dump(R, open(a.out, "w"), indent=1)
    print(json.dumps({k: v for k, v in R.items() if k != "per_refresh"}, indent=1))
