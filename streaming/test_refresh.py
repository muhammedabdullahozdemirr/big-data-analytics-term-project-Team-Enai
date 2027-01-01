import sys, json, random, tempfile
from collections import defaultdict
import polars as pl
from refresh_top20 import run_refresh, chunk_top, canon, top_k, SCHEMA
from snapshots import rank_top, write_snapshot, read_snapshot

OUT = sys.argv[1]
K = 20
rng = random.Random(42)


def rand_pairs(m, items, nmax):
    rows = []
    while len(rows) < m:
        a, b = rng.randrange(items), rng.randrange(items)
        if a != b: rows.append((a, b, rng.randint(1, nmax)))
    return rows


def frame(counts):
    return pl.DataFrame([(a, b, n) for (a, b), n in counts.items()], schema=SCHEMA, orient="row")


def brute_top(counts):
    by = defaultdict(list)
    for (a, b), n in counts.items(): by[a].append((b, n))
    rows = [(a, b, n, r + 1) for a, v in by.items() for r, (b, n) in enumerate(sorted(v, key=lambda x: (-x[1], x[0]))[:K])]
    return canon(pl.DataFrame(rows, schema={**SCHEMA, "rank": pl.Int8}, orient="row"))


counts = defaultdict(int)
for a, b, n in rand_pairs(150_000, 3000, 5): counts[(a, b)] += n
base = frame(counts)
delta_rows = [(h, *r) for h in range(24) for r in rand_pairs(5000, 3200, 3)]
deltas = pl.DataFrame(delta_rows, schema={"hour": pl.Int32, **SCHEMA}, orient="row")

snaps = {}
top, cum, stats, max_aid = run_refresh(base.lazy(), deltas, K, 500, on_snapshot=lambda h, t: snaps.__setitem__(h, canon(t)))

bad_brute = int(not snaps[None].equals(brute_top(counts)))
bad_rank = int(not snaps[None].equals(canon(rank_top(base))))
for h in range(24):
    for hh, a, b, n in delta_rows:
        if hh == h: counts[(a, b)] += n
    bad_brute += not snaps[h].equals(brute_top(counts))
    bad_rank += not snaps[h].equals(canon(rank_top(frame(counts))))

t = top_k(pl.DataFrame([(1, 9, 5), (1, 3, 5), (1, 7, 6), (1, 2, 5)], schema=SCHEMA, orient="row"), 3)
with tempfile.TemporaryDirectory() as d:
    write_snapshot(top, d, 1000, max_t_avail=999)
    back = canon(read_snapshot(d, 1000)).equals(canon(top))
    try: write_snapshot(top, d, 1000, max_t_avail=1000); leak = False
    except AssertionError: leak = True
R = {"base_keys": base.height, "delta_rows": len(delta_rows), "refreshes": len(stats), "snapshots_checked": len(snaps),
     "snapshots_differing_from_brute_force": bad_brute, "snapshots_differing_from_rank_top": bad_rank,
     "new_items_from_deltas": top["aid_a"].n_unique() - base["aid_a"].n_unique(), "lists_changed_total": sum(s["lists_changed"] for s in stats),
     "tie_break": {"input": "(7,6) (9,5) (3,5) (2,5), k=3", "got_aid_b": t["aid_b"].to_list(), "expected_aid_b": [7, 2, 3]},
     "write_snapshot_read_back_equal": back, "write_snapshot_rejects_leakage": leak}
assert bad_brute == 0 and bad_rank == 0 and R["tie_break"]["got_aid_b"] == [7, 2, 3] and back and leak
json.dump(R, open(OUT, "w"), indent=1); print(json.dumps(R))
