import polars as pl

from leakage import assert_no_leak, assign_snapshots

INFOS = [{"t_k": 100, "max_t_avail": 99}, {"t_k": 200, "max_t_avail": 180}, {"t_k": 300, "max_t_avail": 299}]


def sessions(ts):
    return pl.DataFrame({"session": list(range(len(ts))), "t": ts}, schema={"session": pl.Int32, "t": pl.Int32})


def raises(fn):
    try:
        fn()
    except AssertionError:
        return True
    return False


def test_assign_latest_snapshot_not_after_t():
    a = assign_snapshots(sessions([100, 199, 200, 250, 300, 999]), INFOS).sort("session")
    assert a["t_k"].to_list() == [100, 100, 200, 200, 300, 300]
    assert a["max_t_avail"].to_list() == [99, 99, 180, 180, 299, 299]
    assert assert_no_leak(a) == {"sessions_checked": 6, "violations": 0, "min_margin_s": 1}


def test_session_before_first_snapshot_fails():
    assert raises(lambda: assign_snapshots(sessions([99]), INFOS))


def test_next_snapshot_is_rejected():
    a = assign_snapshots(sessions([150]), INFOS).with_columns(pl.lit(200).cast(pl.Int64).alias("t_k"), pl.lit(180).cast(pl.Int64).alias("max_t_avail"))
    assert raises(lambda: assert_no_leak(a))


def test_pair_at_prediction_time_is_rejected():
    a = assign_snapshots(sessions([150]), [{"t_k": 100, "max_t_avail": 150}])
    assert raises(lambda: assert_no_leak(a))
    assert raises(lambda: assert_no_leak(assign_snapshots(sessions([150]), [{"t_k": 100, "max_t_avail": None}])))


if __name__ == "__main__":
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("test_")]
    for name, fn in tests:
        fn()
        print("ok", name)
    print(f"{len(tests)} passed")
