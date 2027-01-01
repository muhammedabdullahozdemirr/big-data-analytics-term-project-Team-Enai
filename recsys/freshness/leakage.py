import polars as pl


def assign_snapshots(sessions, infos):
    """sessions: session, t (ts of the last event of the truncated session). infos: list of snapshot_info dicts.

    Adds t_k (latest snapshot with t_k <= t) and that snapshot's max_t_avail.
    """
    snaps = pl.DataFrame({"t_k": [i["t_k"] for i in infos], "max_t_avail": [i["max_t_avail"] for i in infos]},
                         schema={"t_k": pl.Int64, "max_t_avail": pl.Int64}).sort("t_k")
    out = sessions.with_columns(pl.col("t").cast(pl.Int64)).sort("t").join_asof(snaps, left_on="t", right_on="t_k", strategy="backward")
    assert out["t_k"].null_count() == 0, "session before the first snapshot"
    return out


def assert_no_leak(assigned):
    """Every prediction must use a snapshot with t_k <= t whose newest pair is older than t."""
    assert assigned["max_t_avail"].null_count() == 0, "snapshot without max_t_avail"
    late = assigned.filter(pl.col("t_k") > pl.col("t")).height
    leak = assigned.filter(pl.col("max_t_avail") >= pl.col("t")).height
    assert late == 0 and leak == 0, f"leakage: {late} sessions with t_k > t, {leak} with max_t_avail >= t"
    return {"sessions_checked": assigned.height, "violations": 0,
            "min_margin_s": int((assigned["t"] - assigned["max_t_avail"]).min())}
