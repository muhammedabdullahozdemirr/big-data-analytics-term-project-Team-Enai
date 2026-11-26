import sys, json, os, random
from collections import Counter
import polars as pl
from sliding import step
from ref_sliding import session_pairs

PQ = os.path.expanduser("~/data/otto/local_split/test_sessions_full.parquet")
OUT = sys.argv[1]


def stream_pairs(evs, cuts=()):
    buf, out = [], []
    for k, (aid, ts) in enumerate(evs):
        if k in cuts:
            buf = [tuple(b) for b in json.loads(json.dumps(buf))]
        buf, partners = step(buf, (aid, ts, 0, k))
        for p in partners:
            out.append((p[0], aid))
            out.append((aid, p[0]))
    return out


R = {}

evs = [(100 + k, 1000 + k) for k in range(32)]
c = Counter(stream_pairs(evs))
R["window"] = {"ev1_ev31_paired": c[(100, 130)] == 1, "ev1_ev32_paired": c[(100, 131)] == 1,
               "ev2_ev32_paired": c[(101, 131)] == 1, "matches_ref": c == Counter(session_pairs(evs))}
assert R["window"] == {"ev1_ev31_paired": True, "ev1_ev32_paired": False, "ev2_ev32_paired": True, "matches_ref": True}

evs = [(1, 0), (2, 86400), (3, 86401), (4, 3 * 86400)]
c = Counter(stream_pairs(evs))
R["gap_24h"] = {"gap_86400_paired": c[(1, 2)] == 1, "gap_86401_paired": c[(1, 3)] == 1, "ev2_ev3_paired": c[(2, 3)] == 1,
                "after_2day_gap_pairs": sum(v for k, v in c.items() if 4 in k), "matches_ref": c == Counter(session_pairs(evs))}
assert R["gap_24h"] == {"gap_86400_paired": True, "gap_86401_paired": False, "ev2_ev3_paired": True, "after_2day_gap_pairs": 0, "matches_ref": True}

lf = pl.scan_parquet(PQ)
top = lf.group_by("session").len().sort(["len", "session"], descending=[True, False]).head(200).collect()
df = lf.filter(pl.col("session").is_in(top["session"].to_list())).sort(["session", "ts", "idx"]).collect()
rng = random.Random(42)
n_ev = n_pairs = bad = gaps = 0
for _, g in df.group_by("session", maintain_order=True):
    evs = list(zip(g["aid"].to_list(), g["ts"].to_list()))
    cuts = set(rng.sample(range(len(evs)), k=min(20, len(evs))))
    ref = Counter(session_pairs(evs))
    got = Counter(stream_pairs(evs, cuts))
    n_ev += len(evs); n_pairs += sum(ref.values()); bad += ref != got
    gaps += sum(1 for a, b in zip(evs, evs[1:]) if b[1] - a[1] > 86400)
R["longest_sessions"] = {"sessions": top.height, "min_len": int(top["len"].min()), "max_len": int(top["len"].max()), "events": n_ev,
                         "gaps_over_24h": gaps, "pairs_ref": n_pairs, "sessions_mismatch": bad}
assert bad == 0
json.dump(R, open(OUT, "w"), indent=1); print(json.dumps(R))
