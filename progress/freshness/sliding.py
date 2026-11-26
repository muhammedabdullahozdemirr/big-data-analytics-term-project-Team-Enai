import polars as pl

MAX_PREV = 30
WINDOW = 86400
ORDER = ["session", "ts", "idx"]
PAIR_COLS = ["aid_a", "aid_b", "t_avail", "ts_a", "ts_b", "type_a", "type_b"]


def _matches(lf, k):
    prev = lambda c: pl.col(c).shift(k).over("session")
    return lf.with_columns(prev("aid").alias("aid_p"), prev("ts").alias("ts_p"), prev("type").alias("type_p")).filter(
        pl.col("aid_p").is_not_null() & ((pl.col("ts") - pl.col("ts_p")) <= WINDOW) & (pl.col("aid") != pl.col("aid_p"))
    )


def sliding_pairs(events):
    """Each event pairs with the up to 30 events before it in its session (order ts, idx).

    events: session, aid, ts, type, idx. Returns a LazyFrame with both ordered pairs per match;
    t_avail is the ts of the later event.
    """
    lf = events.lazy().sort(ORDER)
    parts = []
    for k in range(1, MAX_PREV + 1):
        m = _matches(lf, k)
        parts.append(m.select(pl.col("aid_p").alias("aid_a"), pl.col("aid").alias("aid_b"), pl.col("ts").alias("t_avail"),
                              pl.col("ts_p").alias("ts_a"), pl.col("ts").alias("ts_b"),
                              pl.col("type_p").alias("type_a"), pl.col("type").alias("type_b")))
        parts.append(m.select(pl.col("aid").alias("aid_a"), pl.col("aid_p").alias("aid_b"), pl.col("ts").alias("t_avail"),
                              pl.col("ts").alias("ts_a"), pl.col("ts_p").alias("ts_b"),
                              pl.col("type").alias("type_a"), pl.col("type_p").alias("type_b")))
    return pl.concat(parts)


def pair_counts(events):
    """Count matrix of sliding_pairs: DataFrame aid_a, aid_b, n. Aggregates per lag to bound memory."""
    df = events.lazy().sort(ORDER).collect()
    parts = [_matches(df.lazy(), k).group_by("aid_p", "aid").len().collect() for k in range(1, MAX_PREV + 1)]
    fwd = pl.concat(parts).group_by("aid_p", "aid").agg(pl.col("len").sum().alias("n"))
    both = pl.concat([fwd.select(pl.col("aid_p").alias("aid_a"), pl.col("aid").alias("aid_b"), "n"),
                      fwd.select(pl.col("aid").alias("aid_a"), pl.col("aid_p").alias("aid_b"), "n")])
    return both.group_by("aid_a", "aid_b").agg(pl.col("n").sum())
