import polars as pl

from recs import recommend

POP = list(range(900, 920))
NB = pl.DataFrame({"aid": [1, 1, 2], "aid_b": [10, 11, 12], "w": [5.0, 3.0, 4.0]}, schema={"aid": pl.Int32, "aid_b": pl.Int32, "w": pl.Float64})
BUY = pl.DataFrame({"aid": [1, 2, 2], "aid_b": [11, 13, 12], "w": [9.0, 7.0, 1.0]}, schema={"aid": pl.Int32, "aid_b": pl.Int32, "w": pl.Float64})


def events(rows):
    return pl.DataFrame(rows, schema={"session": pl.Int32, "aid": pl.Int32, "ts": pl.Int32, "type": pl.Int8, "idx": pl.Int16}, orient="row")


def labels(pred, session):
    return [int(x) for x in pred.filter(pl.col("session") == session)["labels"][0].split()]


def test_without_buy_table_unchanged():
    ev = events([(7, 1, 100, 0, 0), (7, 2, 200, 1, 1)])
    assert labels(recommend(ev, NB, POP), 7)[:5] == [2, 1, 10, 12, 11]
    assert recommend(ev, NB, POP).equals(recommend(ev, NB, POP, nb_buy=BUY.clear()))


def test_buy_table_only_for_carted_or_ordered_items():
    ev = events([(7, 1, 100, 0, 0), (7, 2, 200, 1, 1)])
    # item 1 was only clicked: its buy neighbours are ignored; item 2 was carted: 12 -> 4 + 1, 13 -> 7
    assert labels(recommend(ev, NB, POP, nb_buy=BUY), 7)[:6] == [2, 1, 13, 10, 12, 11]


def test_buy_counts_when_carted_earlier_than_last_event():
    ev = events([(7, 1, 100, 2, 0), (7, 1, 200, 0, 1)])
    # item 1 was ordered earlier in the session: 11 -> 3 + 9, 10 -> 5
    assert labels(recommend(ev, NB, POP, nb_buy=BUY), 7)[:3] == [1, 11, 10]


def test_always_20_unique():
    ev = events([(7, 1, 100, 0, 0), (8, 5, 100, 1, 0)])
    pred = recommend(ev, NB, POP, nb_buy=BUY)
    assert all(len(set(labels(pred, s))) == 20 for s in (7, 8))


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn(); print("ok", name)
