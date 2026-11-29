import argparse, json, os, shutil
from snapgen import iter_snapshots
from snapshots import write_snapshot
from weights import PAIR_WEIGHT

ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--base", required=True)
ap.add_argument("--base-stats", required=True)
ap.add_argument("--out-dir", required=True)
ap.add_argument("--stats", required=True)
ap.add_argument("--interval", type=int, default=0, help="seconds between snapshots; 0 = only the static snapshot at T0")
ap.add_argument("--n-snapshots", type=int, help="stop after this many snapshots (default: whole test week)")
ap.add_argument("--pct", type=int, default=20)
ap.add_argument("--alpha", type=int, default=1, help="weight of test-week pair counts")
ap.add_argument("--weight", choices=sorted(PAIR_WEIGHT), help="weighted matrix (base must hold the same weight); default is pair counts")
a = ap.parse_args()

shutil.rmtree(a.out_dir, ignore_errors=True)
R = {"interval_s": a.interval, "alpha": a.alpha, "matrix_sample": f"session % 100 < {a.pct}", "pair_rule": "sliding", "weight": a.weight or "count", "base": os.path.basename(a.base), "snapshots": []}
for s in iter_snapshots(a.split, a.base, a.base_stats, a.interval, a.pct, a.n_snapshots, a.alpha, weight=PAIR_WEIGHT[a.weight] if a.weight else None):
    top = s.pop("top")
    write_snapshot(top, a.out_dir, s["t_k"], s["max_t_avail"])
    R["snapshots"].append({**s, "rows": top.height})
    print(f"snapshot {len(R['snapshots'])}: {s['t_k']}", flush=True)
json.dump(R, open(a.stats, "w"), indent=1)
