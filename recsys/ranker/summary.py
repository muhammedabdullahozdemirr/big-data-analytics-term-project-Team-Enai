"""ranker_summary.json: every number is read from the run JSONs under results/ranker."""
import glob, json, os
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(HERE)); RES = f"{ROOT}/results/ranker"
J = lambda n: json.load(open(f"{RES}/{n}.json"))
E = lambda n: os.path.exists(f"{RES}/{n}.json")
rec, v2 = J("ranker_recall"), json.load(open(f"{ROOT}/results/freshness/recs_v2.json"))["systems"]
base = {"rule_order_same_pool_hourly_d50": v2["v2_hourly_d50"]["by_k"]["20"]["recall"], "best_rule_variant_hourly_d20": v2["v2_hourly_d20"]["by_k"]["20"]["recall"],
        "ceiling_first_50_candidates_hourly_d50": v2["v2_hourly_d50"]["by_k"]["50"]["recall"]}
S = {"what": "two-stage recommender: co-visitation candidates (recs_v2 rules, hourly refresh, 50 neighbours, 50 candidates per list) re-ranked by Spark MLlib GBTClassifier models",
     "splits": {"train": {"matrices": "weeks 1-2", "sessions": "week 3, cut with the official testset.py logic (seed 42)", **{k: J("ranker_split_train")[k] for k in ("train", "test")}},
                "eval": {"matrices": "weeks 1-3", "sessions": "week 4 (local_split)", "sessions_count": J("ranker_candidates_eval")["sessions"]},
                "split_code_check": J("ranker_split_check")["check"]},
     "candidates": {}, "features": {}, "models": {}, "recall_eval_split": {"baselines": base, "models": {}}, "decisions_file": "ranker_decisions.json"}
for sp in ("train", "eval", "kaggle"):
    if E(f"ranker_candidates_{sp}"):
        c = J(f"ranker_candidates_{sp}")
        S["candidates"][sp] = {"sessions": c["sessions"], "wall_s": c["wall_s"], "peak_rss_gib": c["peak_rss_gib"], "tables": {l: {k: t[k] for k in ("rows", "bytes", "files")} for l, t in c["tables"].items()},
                               "leakage_check": c["leakage_check"], **({"rule_order": c["rule_order"]} if "rule_order" in c else {})}
    if E(f"ranker_features_{sp}"):
        f = J(f"ranker_features_{sp}")
        S["features"][sp] = {"wall_s": f["wall_s"], "leakage_check": f["leakage_check"], "tables": {l: {k: v for k, v in t.items() if k != "columns"} | {"n_columns": len(t["columns"])} for l, t in f["tables"].items()}}
for f in sorted(glob.glob(f"{RES}/ranker_train_*.json") + glob.glob(f"{RES}/ranker_kaggle_train_*.json") + glob.glob(f"{RES}/ranker_time_*.json") + glob.glob(f"{RES}/ranker_smoke_*.json")):
    r = json.load(open(f))
    S["models"][r["label"]] = {k: r[k] for k in ("target", "variant", "params", "train_rows", "train_positives", "train_negatives", "negatives_per_positive", "sessions_with_positive", "session_sample_fraction",
                                                 "negative_sampling", "fit_s", "wall_s", "submit_wall_s", "usd_this_job", "holdout", "feature_importance")} | {"n_features": len(r["features"]), "workers": r["cluster"]["workers"],
                                                 "trained_on": r["args"]["features"].split("/")[-2]}
for k, v in rec.items():
    S["recall_eval_split"]["models"][k] = {"recall20": v["recall20"], "hits": v["hits"], "difference_to": v["difference_to"]}
t = {}
for lab, m in S["models"].items():
    if (lab == "train_orders_norm" or lab.startswith("time_orders_norm")):
        t.setdefault(m["workers"], []).append({"label": lab, "fit_s": m["fit_s"], "spark_wall_s": m["wall_s"], "train_rows": m["train_rows"]})
S["training_time_by_workers"] = {"what": "same job (orders target, normalised features, maxIter 50, maxDepth 5), n2-standard-2 workers", "runs": {str(w): t[w] for w in sorted(t)}}
led = [e for e in json.load(open(f"{ROOT}/results/cluster_ledger.json")) if e.get("night") == "ranker"]
S["cost"] = {"clusters": [{"name": e["name"], "workers": e["workers"], "usd_per_h": e["usd_per_h"], "hours": round(((e["deleted"] or 0) - e["created"]) / 3600, 3) if e.get("deleted") else None,
                           "usd": round(e["usd_per_h"] * (e["deleted"] - e["created"]) / 3600, 3) if e.get("deleted") else None} for e in led],
             "ranker_usd": round(sum(e["usd_per_h"] * (e["deleted"] - e["created"]) / 3600 for e in led if e.get("deleted")), 2),
             "project_total_usd": round(sum(e["usd_per_h"] * (e["deleted"] - e["created"]) / 3600 for e in json.load(open(f"{ROOT}/results/cluster_ledger.json")) if e.get("deleted")), 2), "source": "cluster_ledger.json (list prices x cluster lifetime)"}
if E("ranker_submission_v3"):
    S["kaggle_v3"] = J("ranker_submission_v3") | {"note": "locally the hourly refresh reads the untruncated test-week sessions; the official test set only has truncated sessions, so the refresh and the 7-day popularity see fewer events than in the evaluation split",
                                                   "models": "larger setting (maxIter 150, maxDepth 6), normalised features, trained on the evaluation split (week-4 labels, 3-week matrices); applied to candidates from 4-week matrices"}
json.dump(S, open(f"{RES}/ranker_summary.json", "w"), indent=1)
print(json.dumps({"recall": {k: v["recall20"]["total"] for k, v in S["recall_eval_split"]["models"].items()}, "cost": S["cost"]["ranker_usd"], "total": S["cost"]["project_total_usd"], "time": S["training_time_by_workers"]["runs"]}, indent=1))
