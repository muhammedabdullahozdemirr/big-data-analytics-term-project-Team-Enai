import os, sys
import polars as pl

HIST, N_REC, CHUNK = 10, 20, 200_000
TYPES = ("clicks", "carts", "orders")
WEIGHTS = {"clicks": 0.10, "carts": 0.30, "orders": 0.60}


def popularity(train):
    return (train.lazy().group_by("aid").len().sort(["len", "aid"], descending=[True, False])
                 .head(N_REC).collect(engine="streaming")["aid"].to_list())


def top_neighbours(counts, k):
    return (counts.sort(["aid_a", "n", "aid_b"], descending=[False, True, False])
                  .with_columns(pl.int_range(pl.len()).over("aid_a").alias("rk")).filter(pl.col("rk") < k)
                  .select(pl.col("aid_a").alias("aid"), "aid_b", pl.col("n").alias("w")))


def recommend(test, nb, pop, nb_buy=None):
    """Same logic as eda/scripts/c1_recs.py. test: truncated test events; nb: aid, aid_b, w. Returns session, labels.

    nb_buy: optional second neighbour table, used only for history items the session carted or ordered; its w is added to the score.
    """
    hist = (test.sort(["session", "ts", "idx"], descending=[False, True, True], maintain_order=True)
                .unique(subset=["session", "aid"], keep="first", maintain_order=True)
                .with_columns(pl.int_range(pl.len()).over("session").alias("rk")).filter(pl.col("rk") < HIST).select("session", "aid", "rk"))
    sessions = hist["session"].unique().sort()
    pop_df = pl.DataFrame({"aid": pop, "pscore": list(range(N_REC, 0, -1))}, schema={"aid": pl.Int32, "pscore": pl.Int32})
    bought = test.filter(pl.col("type") > 0).select("session", "aid").unique() if nb_buy is not None else None
    out = []
    for i in range(0, len(sessions), CHUNK):
        ids = sessions[i:i + CHUNK]; h = hist.filter(pl.col("session").is_in(ids.implode()))
        hist_part = h.select("session", pl.col("aid").alias("cand"), (1000 - pl.col("rk")).cast(pl.Float64).alias("score") * 1e6)
        cov_part = h.join(nb, on="aid", how="inner").select("session", pl.col("aid_b").alias("cand"), pl.col("w").cast(pl.Float64).alias("score"))
        if nb_buy is not None:
            cov_part = pl.concat([cov_part, h.join(bought, on=["session", "aid"], how="semi").join(nb_buy, on="aid", how="inner")
                                               .select("session", pl.col("aid_b").alias("cand"), pl.col("w").cast(pl.Float64).alias("score"))])
        cov_part = cov_part.group_by("session", "cand").agg(pl.col("score").sum())
        cov_part = cov_part.join(h.select("session", pl.col("aid").alias("cand")), on=["session", "cand"], how="anti")
        pop_part = (pl.DataFrame({"session": ids}, schema={"session": pl.Int32}).join(pop_df, how="cross")
                      .select("session", pl.col("aid").alias("cand"), pl.col("pscore").cast(pl.Float64).alias("score") * 1e-3))
        pop_part = pop_part.join(hist_part.select("session", "cand"), on=["session", "cand"], how="anti").join(cov_part.select("session", "cand"), on=["session", "cand"], how="anti")
        allc = pl.concat([hist_part, cov_part, pop_part]).sort(["session", "score", "cand"], descending=[False, True, False])
        out.append(allc.with_columns(pl.int_range(pl.len()).over("session").alias("rk")).filter(pl.col("rk") < N_REC)
                       .group_by("session", maintain_order=True).agg(pl.col("cand").cast(pl.Utf8).str.join(" ").alias("labels")))
    return pl.concat(out)


def evaluate(pred, labels_path, clone, group=None):
    """Official evaluator functions applied per chunk of label lines; sums of hits and label counts give the same recall as get_scores.

    group: optional dict session -> key; adds the same metrics per key under "by_group".
    """
    os.environ.setdefault("TQDM_DISABLE", "1")
    if clone not in sys.path:
        sys.path.insert(0, clone)
    from src.evaluate import evaluate_sessions, num_events, prepare_labels, prepare_predictions, weighted_recalls
    acc = {}
    with open(labels_path) as f:
        while True:
            lines = [l for l in (f.readline() for _ in range(CHUNK)) if l]
            if not lines:
                break
            labels = prepare_labels(lines)
            part = pred.join(pl.DataFrame({"session": list(labels)}, schema={"session": pl.Int32}), on="session", how="semi")
            preds = prepare_predictions([f"{s}_{t},{l}" for s, l in part.iter_rows() for t in TYPES])
            subs = {}
            for s, l in labels.items():
                subs.setdefault(group[s] if group else None, {})[s] = l
            for g, sub in subs.items():
                hits, total = acc.setdefault(g, (dict.fromkeys(TYPES, 0.0), dict.fromkeys(TYPES, 0)))
                for t, n in num_events(sub, N_REC).items():
                    total[t] += n
                for e in evaluate_sessions(sub, preds, N_REC).values():
                    for t in TYPES:
                        hits[t] += e[t] or 0

    def score(hits, total):
        r = {t: hits[t] / total[t] for t in TYPES}
        r["total"] = weighted_recalls(r, WEIGHTS)
        return {"recall20": {k: round(v, 5) for k, v in r.items()}, "hits": {t: int(hits[t]) for t in TYPES}, "labels": dict(total)}

    out = score({t: sum(h[t] for h, _ in acc.values()) for t in TYPES}, {t: sum(n[t] for _, n in acc.values()) for t in TYPES})
    if group:
        out["by_group"] = {g: score(*acc[g]) for g in acc}
    return out
