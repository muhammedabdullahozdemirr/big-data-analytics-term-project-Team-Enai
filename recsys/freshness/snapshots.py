import glob, os
import polars as pl

TOPK = 20
SNAP_COLS = ["aid_a", "aid_b", "count", "rank"]
SNAP_SCHEMA = {"aid_a": pl.Int32, "aid_b": pl.Int32, "count": pl.Int64, "rank": pl.Int8}


def rank_top(counts, k=TOPK):
    """counts (aid_a, aid_b, count) -> top-k neighbours per aid_a with rank 1..k.

    Order: count descending, ties by aid_b ascending.
    """
    return (counts.lazy().sort(["aid_a", "count", "aid_b"], descending=[False, True, False])
                  .with_columns((pl.int_range(pl.len()).over("aid_a") + 1).alias("rank"))
                  .filter(pl.col("rank") <= k).select(SNAP_COLS).cast(SNAP_SCHEMA).collect())


def snapshot_path(out_dir, t_k):
    return os.path.join(out_dir, f"snapshot_{int(t_k)}.parquet")


def write_snapshot(top, out_dir, t_k, max_t_avail=None):
    """Write snapshot S_k taken at time t_k (epoch seconds). top: output of rank_top.

    max_t_avail: largest t_avail of any pair counted in the snapshot; must be < t_k (leakage rule).
    Returns the file path.
    """
    top = top.select(SNAP_COLS).cast(SNAP_SCHEMA).sort(["aid_a", "rank"])
    if top.height:
        assert top["rank"].min() >= 1 and top["rank"].max() <= TOPK, "rank outside 1..20"
        assert not top.select(pl.struct("aid_a", "rank").is_duplicated().any()).item(), "duplicate (aid_a, rank)"
    if max_t_avail is not None:
        assert int(max_t_avail) < int(t_k), f"leakage: max_t_avail {max_t_avail} >= t_k {t_k}"
    os.makedirs(out_dir, exist_ok=True)
    path = snapshot_path(out_dir, t_k)
    meta = {"t_k": str(int(t_k)), "max_t_avail": "" if max_t_avail is None else str(int(max_t_avail))}
    top.write_parquet(path, metadata=meta)
    return path


def read_snapshot(out_dir, t_k):
    """Snapshot S_k as a DataFrame: aid_a, aid_b, count, rank."""
    return pl.read_parquet(snapshot_path(out_dir, t_k)).select(SNAP_COLS)


def snapshot_info(out_dir, t_k):
    """{'t_k': int, 'max_t_avail': int or None} stored with the snapshot."""
    m = pl.read_parquet_metadata(snapshot_path(out_dir, t_k))
    return {"t_k": int(m["t_k"]), "max_t_avail": int(m["max_t_avail"]) if m["max_t_avail"] else None}


def list_snapshots(out_dir):
    """Sorted snapshot times T_k available in out_dir."""
    return sorted(int(os.path.basename(p)[len("snapshot_"):-len(".parquet")]) for p in glob.glob(os.path.join(out_dir, "snapshot_*.parquet")))


def snapshot_for(times, t):
    """Latest T_k with T_k <= t, or None if there is none."""
    ok = [x for x in times if x <= t]
    return max(ok) if ok else None
