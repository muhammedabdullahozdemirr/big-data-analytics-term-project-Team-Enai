import random
from collections import Counter

import polars as pl

from sliding import MAX_PREV, PAIR_COLS, WINDOW, pair_counts, sliding_pairs

SCHEMA = {"session": pl.Int32, "aid": pl.Int32, "ts": pl.Int32, "type": pl.Int8, "idx": pl.Int16}


def frame(rows):
    return pl.DataFrame(rows, schema=SCHEMA, orient="row")


def session(aids, ts=None, sid=1, types=None):
    n = len(aids)
    ts = ts or list(range(1000, 1000 + n))
    types = types or [0] * n
    return [(sid, aids[i], ts[i], types[i], i) for i in range(n)]


def brute(rows):
    out, by = [], {}
    for r in rows:
        by.setdefault(r[0], []).append(r)
    for ev in by.values():
        ev.sort(key=lambda r: (r[2], r[4]))
        for j in range(len(ev)):
            for i in range(max(0, j - MAX_PREV), j):
                _, ai, ti, yi, _ = ev[i]
                _, aj, tj, yj, _ = ev[j]
                if tj - ti <= WINDOW and ai != aj:
                    out.append((ai, aj, tj, ti, tj, yi, yj))
                    out.append((aj, ai, tj, tj, ti, yj, yi))
    return sorted(out)


def run(rows):
    return sorted(sliding_pairs(frame(rows)).select(PAIR_COLS).collect().rows())


def ab(rows):
    return Counter((r[0], r[1]) for r in run(rows))


def test_output_columns():
    assert sliding_pairs(frame(session([1, 2]))).collect().columns == PAIR_COLS


def test_basic_both_directions():
    rows = session([10, 20], ts=[100, 160], types=[0, 2])
    assert run(rows) == [(10, 20, 160, 100, 160, 0, 2), (20, 10, 160, 160, 100, 2, 0)]


def test_same_ts_ordered_by_idx_and_counted_once():
    rows = session([1, 2, 3], ts=[500, 500, 500])
    assert ab(rows) == Counter({(1, 2): 1, (2, 1): 1, (1, 3): 1, (3, 1): 1, (2, 3): 1, (3, 2): 1})
    assert all(r[2] == 500 for r in run(rows))


def test_31st_event_pairs_with_1st():
    rows = session(list(range(1, 32)))
    c = ab(rows)
    assert c[(1, 31)] == 1 and c[(31, 1)] == 1
    assert sum(c.values()) == 2 * (31 * 30 // 2)


def test_32nd_event_does_not_pair_with_1st():
    rows = session(list(range(1, 33)))
    c = ab(rows)
    assert c[(1, 32)] == 0 and c[(32, 1)] == 0
    assert c[(2, 32)] == 1 and c[(1, 31)] == 1
    assert sum(c.values()) == 2 * (32 * 31 // 2 - 1)


def test_long_session_matches_brute():
    rows = session(list(range(1, 36)) + [5, 6, 7, 1, 1])
    assert run(rows) == brute(rows)


def test_window_boundary_inclusive():
    assert sum(ab(session([1, 2], ts=[1000, 1000 + WINDOW])).values()) == 2
    assert sum(ab(session([1, 2], ts=[1000, 1000 + WINDOW + 1])).values()) == 0


def test_window_cuts_only_old_events():
    c = ab(session([1, 2, 3], ts=[0, 50000, 100000]))
    assert c == Counter({(1, 2): 1, (2, 1): 1, (2, 3): 1, (3, 2): 1})


def test_repeated_aid():
    assert sum(ab(session([7, 7, 7])).values()) == 0
    assert ab(session([1, 2, 1])) == Counter({(1, 2): 2, (2, 1): 2})


def test_single_event_and_empty():
    assert run(session([1])) == []
    assert sliding_pairs(frame([])).collect().height == 0


def test_sessions_do_not_mix():
    rows = session([1, 2], sid=1) + session([3, 4], sid=2)
    assert ab(rows) == Counter({(1, 2): 1, (2, 1): 1, (3, 4): 1, (4, 3): 1})


def test_input_order_irrelevant():
    rows = session(list(range(1, 41)), sid=1) + session([9, 8, 9, 7], ts=[5, 5, 6, 6], sid=2)
    shuffled = rows[:]
    random.Random(0).shuffle(shuffled)
    assert run(shuffled) == run(rows) == brute(rows)


def test_random_sessions_match_brute():
    rng = random.Random(42)
    rows = []
    for sid in range(300):
        n = rng.choice([1, 2, 5, 29, 30, 31, 32, 45, 80])
        t = rng.randrange(10**6)
        for i in range(n):
            t += rng.choice([0, 0, 1, 60, 3600, 40000, WINDOW, WINDOW + 1])
            rows.append((sid, rng.randrange(12), t, rng.randrange(3), i))
    assert run(rows) == brute(rows)
    got = {(a, b): n for a, b, n in pair_counts(frame(rows)).rows()}
    assert got == dict(Counter((r[0], r[1]) for r in brute(rows)))


if __name__ == "__main__":
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("test_")]
    for name, fn in tests:
        fn()
        print("ok", name)
    print(f"{len(tests)} passed")
