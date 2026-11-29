import random

import polars as pl

from sliding import pair_counts, sliding_pairs
from weights import PAIR_WEIGHT, SPAN, TRAIN_T0, weighted_counts

KEY = ["aid_a", "aid_b"]


def events(rows):
    return pl.DataFrame(rows, schema={"session": pl.Int32, "aid": pl.Int32, "ts": pl.Int32, "type": pl.Int8, "idx": pl.Int16}, orient="row")


def test_single_pair_weights():
    w = weighted_counts(events([(1, 10, TRAIN_T0 + 100, 0, 0), (1, 20, TRAIN_T0 + 400, 1, 1)])).sort(KEY)
    # (10, 20): time of event 10, type of event 20 (cart -> 6); (20, 10): time of event 20, type of event 10 (click -> 1)
    assert w.rows() == [(10, 20, 1, SPAN + 300, 6), (20, 10, 1, SPAN + 1200, 1)]


def test_matches_sliding_pairs_on_random_sessions():
    rnd = random.Random(7)
    rows = []
    for s in range(40):
        t = TRAIN_T0 + rnd.randrange(10**6)
        for i in range(rnd.randrange(1, 70)):
            t += rnd.choice([0, 1, 50, 3000, 90000])
            rows.append((s, rnd.randrange(12), t, rnd.choice([0, 0, 0, 1, 2]), i))
    ev = events(rows)
    got = weighted_counts(ev).sort(KEY)
    ref = (sliding_pairs(ev).group_by(KEY).agg(pl.len().cast(pl.Int64).alias("n"), PAIR_WEIGHT["general"].sum().alias("general"),
                                              PAIR_WEIGHT["cartorder"].sum().alias("cartorder")).collect().sort(KEY))
    assert got.equals(ref)
    assert got.select(*KEY, pl.col("n").cast(pl.UInt32)).equals(pair_counts(ev).sort(KEY).select(*KEY, pl.col("n").cast(pl.UInt32)))


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn(); print("ok", name)
