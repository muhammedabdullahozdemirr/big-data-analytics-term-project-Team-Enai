"""ranker_feat_summary.json: every number is read from the run JSONs under results/ranker."""
import json, os
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(HERE)); RES = f"{ROOT}/results/ranker"
J = lambda n: json.load(open(f"{RES}/{n}.json"))
E = lambda n: os.path.exists(f"{RES}/{n}.json")
TYPES = ("clicks", "carts", "orders")


def group(c):
    if c in ("rk", "tier"): return "rule_order"
    if c.startswith("s_"): return "session"
    if c.startswith(("it_", "it7_", "pop_")): return "item"
    if c[:2] in ("g_", "c_", "b_"): return "matrix"
    return "session_item"


def is_new(c):
    return c.startswith(("it_", "it7_")) or c == "s_clicks" or c.endswith(("_last_ratio", "_last3_ratio", "_lastrank"))


v3, rec, base = J("ranker_summary"), J("ranker_feat_recall"), J("ranker_recall")
rows = {"best_rule_variant_hourly_d20": json.load(open(f"{ROOT}/results/freshness/recs_v2.json"))["systems"]["v2_hourly_d20"]["by_k"]["20"]["recall"],
        "gbt_norm_big_k50": base["gbt_norm_big"]["recall20"]}
S = {"what": "same GBT setting as v3 (150 trees, depth 6, 20 negatives per session, normalised features) with added item, session and last-item matrix features; round 1 k=50, round 2 k=100 candidates per list",
     "recall_eval_split": {"best_rule_variant_hourly_d20": rows["best_rule_variant_hourly_d20"], "gbt_norm_big_k50": rows["gbt_norm_big_k50"]},
     "rounds": {}, "threshold": {"gain_needed_vs_gbt_norm_big_k50": 0.005}}
for k in (50, 100):
    key = f"gbt_feat_k{k}"
    if key not in rec: continue
    S["recall_eval_split"][key] = rec[key]["recall20"] | {"difference_to": rec[key]["difference_to"]}
    R = {"models": {}, "features": {}}
    for sp in ("train", "eval"):
        f = J(f"ranker_feat_features_{sp}_k{k}")
        R["features"][sp] = {"spark_wall_s": f["wall_s"], "rows_per_list": {l: t["rows"] for l, t in f["tables"].items()}, "session_leakage_check": f["leakage_check"],
                             "item_feature_leakage_check": f["item_feature_leakage_check"]}
    for t in TYPES:
        m = J(f"ranker_feat_train_{t}_k{k}")
        g, new = {}, 0.0
        for x in m["feature_importance"]:
            g[group(x["feature"])] = g.get(group(x["feature"]), 0.0) + x["importance"]
            new += x["importance"] if is_new(x["feature"]) else 0.0
        R["models"][t] = {k2: m[k2] for k2 in ("train_rows", "train_positives", "negatives_per_positive", "session_sample_fraction", "fit_s", "wall_s", "params", "holdout")} | {
            "n_features": len(m["features"]), "importance_by_group": {a: round(b, 4) for a, b in sorted(g.items(), key=lambda z: -z[1])},
            "importance_of_added_features": round(new, 4), "top10": [(x["feature"], round(x["importance"], 4)) for x in m["feature_importance"][:10]]}
    R["score_spark_wall_s"] = J(f"ranker_feat_score_eval_k{k}")["wall_s"]
    S["rounds"][f"k{k}"] = R
if "gbt_feat_k50" in rec:
    gain = rec["gbt_feat_k50"]["difference_to"]["gbt_norm_big_k50"]
    S["threshold"] |= {"round1_gain": gain, "met": gain >= 0.005, "kaggle_v4": "prepared" if E("ranker_feat_submission_v4") else "skipped (gain below threshold)"}
for sp in ("eval", "train"):
    c = J(f"ranker_feat_candidates_{sp}")
    S.setdefault("candidates_k100", {})[sp] = {k2: c[k2] for k2 in ("sessions", "wall_s", "rule_order") if k2 in c}
led = json.load(open(f"{ROOT}/results/cluster_ledger.json"))
tot = sum(e["usd_per_h"] * (e["deleted"] - e["created"]) / 3600 for e in led if e.get("deleted"))
S["cost"] = {"project_total_usd": round(tot, 2), "before_feat_stage_usd": v3["cost"]["project_total_usd"], "feat_stage_usd": round(tot - v3["cost"]["project_total_usd"], 2),
             "open_ledger_entries": [e["name"] for e in led if not e.get("deleted")], "source": "cluster_ledger.json (list prices x cluster lifetime)"}
json.dump(S, open(f"{RES}/ranker_feat_summary.json", "w"), indent=1)
print(json.dumps({k: v for k, v in S.items() if k in ("recall_eval_split", "threshold", "cost")}, indent=1))
for k, R in S["rounds"].items():
    for t, m in R["models"].items():
        print(k, t, m["train_rows"], m["fit_s"], m["wall_s"], m["importance_by_group"], "added", m["importance_of_added_features"])
