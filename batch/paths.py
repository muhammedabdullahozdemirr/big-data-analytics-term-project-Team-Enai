"""Locations of batch result files. Shell use: python3 paths.py <file name> prints the path of a result file."""
import glob, os, re, sys

BATCH = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(BATCH)
RES = os.environ.get("OTTO_RESULTS", os.path.join(ROOT, "results"))
# run logs, event logs, node samples and runner state: local only, never committed
LOCAL = os.environ.get("OTTO_LOCAL", os.path.join(ROOT, "_local", "batch"))

RULES = [(r"(cluster_ledger|kaggle_scores)\.json$", ""), (r"e1b?_", "batch/e1"), (r"e2b?_", "batch/e2"), (r"(e3|e5|e5b|e3e5)_", "batch/e3_e5"),
         (r"(e6|e6gen)_", "batch/e6"), (r"i2_", "batch/i2"), (r"n4_|(scaling_4x|highmem_single|fault_injection|projection)\.json$", "batch/n4"),
         (r"(eval/)?recall_", "batch/recall"), (r"lref|jsonl_vs_parquet_check", "batch/local")]


def place(name):
    return next((d for pat, d in RULES if re.match(pat, name)), "batch/analysis")


def rp(name):
    return os.path.join(RES, place(name), name)


def src(name):
    """Repository-relative path of a result file, for source labels."""
    return os.path.relpath(rp(name), ROOT)


def rglob(pattern):
    return sorted(glob.glob(os.path.join(RES, "batch", "*", pattern)), key=os.path.basename)


def lp(name):
    p = os.path.join(LOCAL, name); os.makedirs(os.path.dirname(p), exist_ok=True); return p


def evpath(path):
    """Event log path stored in a run JSON; falls back to the local event log folder when the stored path is gone."""
    return path if os.path.exists(path) else os.path.join(LOCAL, "eventlogs", os.path.basename(path))


def gcp_project():
    v = os.environ.get("PROJECT_ID")
    if not v: sys.exit("PROJECT_ID is not set. Run: export PROJECT_ID=<your GCP project id>")
    return v


def gcp_bucket():
    return os.environ.get("BUCKET") or f"gs://{gcp_project()}-otto"


if __name__ == "__main__":
    print(LOCAL if sys.argv[1] == "--local" else rp(sys.argv[1]))
