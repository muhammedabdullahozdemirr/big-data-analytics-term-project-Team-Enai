import os
import polars as pl

PQ = os.path.expanduser("~/data/otto/local_split/test_sessions_full.parquet")


def load_slice(pq=PQ, start_h=0.0, hours=1.0, mod=100):
    lf = pl.scan_parquet(pq)
    t0 = lf.select(pl.col("ts").min()).collect().item() + int(start_h * 3600)
    t1 = t0 + int(hours * 3600)
    df = lf.filter((pl.col("ts") >= t0) & (pl.col("ts") < t1) & (pl.col("session") % 100 < mod)).sort(["ts", "session", "idx"]).collect()
    return df, {"parquet": os.path.basename(pq), "start_h": start_h, "hours": hours, "session_mod_lt": mod, "ts_from": t0, "ts_to_excl": t1,
                "events": df.height, "sessions": df["session"].n_unique()}
