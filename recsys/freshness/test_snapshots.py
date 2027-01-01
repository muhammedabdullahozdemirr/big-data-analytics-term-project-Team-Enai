import tempfile

import polars as pl

from snapshots import SNAP_COLS, SNAP_SCHEMA, list_snapshots, rank_top, read_snapshot, snapshot_for, snapshot_info, write_snapshot


def counts(rows):
    return pl.DataFrame(rows, schema={"aid_a": pl.Int32, "aid_b": pl.Int32, "count": pl.Int64}, orient="row")


def test_rank_order_and_ties():
    top = rank_top(counts([(1, 9, 5), (1, 3, 7), (1, 4, 5), (1, 2, 5), (2, 1, 1)]))
    assert top.columns == SNAP_COLS and dict(top.schema) == SNAP_SCHEMA
    assert top.rows() == [(1, 3, 7, 1), (1, 2, 5, 2), (1, 4, 5, 3), (1, 9, 5, 4), (2, 1, 1, 1)]


def test_rank_keeps_top_20():
    top = rank_top(counts([(1, b, 100 - b) for b in range(2, 40)] + [(1, 50, 98)]))
    assert top.height == 20 and top["rank"].to_list() == list(range(1, 21))
    assert top["aid_b"].to_list()[:3] == [2, 50, 3]
    assert rank_top(counts([(1, b, 1) for b in range(30, 0, -1)]))["aid_b"].to_list() == list(range(1, 21))


def test_roundtrip_and_info():
    top = rank_top(counts([(1, 2, 3), (1, 3, 3), (2, 1, 3)]))
    with tempfile.TemporaryDirectory() as d:
        write_snapshot(top, d, 2000, max_t_avail=1999)
        write_snapshot(top.head(1), d, 1000)
        assert list_snapshots(d) == [1000, 2000]
        assert read_snapshot(d, 2000).equals(top)
        assert snapshot_info(d, 2000) == {"t_k": 2000, "max_t_avail": 1999}
        assert snapshot_info(d, 1000) == {"t_k": 1000, "max_t_avail": None}


def test_write_rejects_leakage_and_bad_rank():
    top = rank_top(counts([(1, 2, 3)]))
    with tempfile.TemporaryDirectory() as d:
        for bad in (lambda: write_snapshot(top, d, 2000, max_t_avail=2000),
                    lambda: write_snapshot(top.with_columns(pl.lit(21).alias("rank")), d, 2000),
                    lambda: write_snapshot(pl.concat([top, top]), d, 2000)):
            try:
                bad()
            except AssertionError:
                continue
            raise RuntimeError("expected AssertionError")
        assert list_snapshots(d) == []


def test_snapshot_for():
    times = [100, 200, 300]
    assert snapshot_for(times, 99) is None
    assert snapshot_for(times, 100) == 100
    assert snapshot_for(times, 299) == 200
    assert snapshot_for(times, 10**9) == 300


if __name__ == "__main__":
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("test_")]
    for name, fn in tests:
        fn()
        print("ok", name)
    print(f"{len(tests)} passed")
