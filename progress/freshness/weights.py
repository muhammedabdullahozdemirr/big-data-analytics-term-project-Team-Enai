import polars as pl
from sliding import MAX_PREV, ORDER, _matches

TYPE_W = {0: 1, 1: 6, 2: 3}
TRAIN_T0, TRAIN_T1 = 1659304800, 1661119199
SPAN = TRAIN_T1 - TRAIN_T0


def general(ts):
    """Time weight of one pair as an integer: SPAN * (1 + 3 * (ts - TRAIN_T0) / SPAN); same as progress/scripts/recall_job.py."""
    return SPAN + 3 * (ts.cast(pl.Int64) - TRAIN_T0)


def cartorder(tp):
    return pl.when(tp == 1).then(TYPE_W[1]).when(tp == 2).then(TYPE_W[2]).otherwise(TYPE_W[0]).cast(pl.Int64)


# weight of one sliding pair (columns of sliding.PAIR_COLS): time of the aid_a event, type of the aid_b event
PAIR_WEIGHT = {"general": general(pl.col("ts_a")), "cartorder": cartorder(pl.col("type_b"))}


def weighted_counts(events):
    """Sliding pairs of events aggregated to aid_a, aid_b, n, general, cartorder. Aggregates per lag to bound memory."""
    df = events.lazy().sort(ORDER).collect()
    parts = [_matches(df.lazy(), k).group_by("aid_p", "aid").agg(
                 pl.len().cast(pl.Int64).alias("n"),
                 general(pl.col("ts_p")).sum().alias("g_f"), general(pl.col("ts")).sum().alias("g_r"),
                 cartorder(pl.col("type")).sum().alias("c_f"), cartorder(pl.col("type_p")).sum().alias("c_r")).collect()
             for k in range(1, MAX_PREV + 1)]
    fwd = pl.concat(parts).group_by("aid_p", "aid").agg(pl.col("n", "g_f", "g_r", "c_f", "c_r").sum())
    both = pl.concat([fwd.select(pl.col("aid_p").alias("aid_a"), pl.col("aid").alias("aid_b"), "n", pl.col("g_f").alias("general"), pl.col("c_f").alias("cartorder")),
                      fwd.select(pl.col("aid").alias("aid_a"), pl.col("aid_p").alias("aid_b"), "n", pl.col("g_r").alias("general"), pl.col("c_r").alias("cartorder"))])
    return both.group_by("aid_a", "aid_b").agg(pl.col("n", "general", "cartorder").sum())
