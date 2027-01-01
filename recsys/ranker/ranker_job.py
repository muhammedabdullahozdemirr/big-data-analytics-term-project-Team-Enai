"""Spark job of the ranker. Modes: features (joins on the candidate tables), train (MLlib GBTClassifier), score (re-rank, first 20 per session)."""
import argparse, json, time
from pyspark.sql import SparkSession, Window as W, functions as F

TYPES = ("clicks", "carts", "orders")
LIST_OF = {"clicks": "clicks", "carts": "buys", "orders": "buys"}
SCORES = ["g_sum", "g_max", "c_sum", "c_max", "b_sum", "b_max", "pop_clicks", "pop_carts", "pop_orders"]
RANKED = ["g_sum", "c_sum", "b_sum", "pop_clicks", "pop_carts", "pop_orders"]
COMMON = ["rk", "tier", "hist_score", "hist_rk", "g_cnt", "c_cnt", "b_cnt", "g_minrank", "c_minrank", "in_hist", "h_clicks", "h_carts", "h_orders", "ev_since", "sec_since",
          "s_len", "s_items", "s_dur", "s_carts", "s_orders"]
FEATS = {"raw": COMMON + SCORES, "norm": COMMON + [f"{c}_ratio" for c in SCORES] + [f"{c}_rank" for c in RANKED]}
# "feat": the normalised set plus the added features. Groups are used for the importance report.
LAST = [f"{p}_{x}" for p in "gcb" for x in ("last", "last3")]
ITEM = ["it_clicks_pd", "it_carts_pd", "it_orders_pd", "it7_clicks", "it7_carts", "it7_orders", "it_cart2order", "it_click2cart", "it_trend"]
NEW = {"item": ITEM, "session": ["s_clicks"], "matrix": [f"{c}_ratio" for c in LAST] + [f"{p}_lastrank" for p in "gcb"]}
FEATS["feat"] = FEATS["norm"] + NEW["item"] + NEW["session"] + NEW["matrix"]
GROUPS = {"item": ITEM + [c for c in FEATS["norm"] if c.startswith("pop_")], "session": ["s_len", "s_items", "s_dur", "s_carts", "s_orders", "s_clicks"],
          "session_item": ["in_hist", "h_clicks", "h_carts", "h_orders", "ev_since", "sec_since", "hist_score", "hist_rk"],
          "matrix": [c for c in FEATS["feat"] if c[:2] in ("g_", "c_", "b_")], "rule_order": ["rk", "tier"]}

ap = argparse.ArgumentParser()
ap.add_argument("mode", choices=["features", "train", "score"])
ap.add_argument("--root", help="candidate folder of one split: clicks/, buys/, sessions.parquet")
ap.add_argument("--events", help="truncated test sessions of the split")
ap.add_argument("--labels", help="labels parquet (session, type, aid); omitted for the official test set")
ap.add_argument("--features", help="feature folder (output of features, input of train and score)")
ap.add_argument("--k", type=int, default=50, help="candidates per list; features: keep the first k of a longer candidate table")
ap.add_argument("--item-events", help="features: events of the period the split's matrices were built from; adds the item features")
ap.add_argument("--depth", type=int, default=50)
ap.add_argument("--target", choices=TYPES)
ap.add_argument("--variant", choices=list(FEATS))
ap.add_argument("--max-rows", type=int, default=5_000_000)
ap.add_argument("--neg-per-session", type=int, default=20)
ap.add_argument("--max-iter", type=int, default=50)
ap.add_argument("--max-depth", type=int, default=5)
ap.add_argument("--model", help="model folder (train: output)")
ap.add_argument("--models", nargs="+", help="score: target:variant:model-folder")
ap.add_argument("--partitions", type=int, default=40)
ap.add_argument("--out")
ap.add_argument("--label", required=True)
a = ap.parse_args()
spark = SparkSession.builder.appName(a.label).getOrCreate()
sc = spark.sparkContext
t_run = time.time()
R = {"label": a.label, "mode": a.mode, "app_id": sc.applicationId, "spark_version": spark.version, "executors": sc._jsc.sc().getExecutorMemoryStatus().size() - 1,
     "default_parallelism": sc.defaultParallelism, "args": {k: v for k, v in vars(a).items() if v is not None}}


def above(c):
    return lambda v: v > F.col(c)


def features():
    ses = spark.read.parquet(f"{a.root}/sessions.parquet")
    ev = spark.read.parquet(a.events).join(ses, "session")
    # prediction time t = last event of the truncated session; no event may be newer
    R["leakage_check"] = {"sessions": ses.count(), "events_newer_than_prediction_time": ev.filter(F.col("ts") > F.col("t")).count()}
    assert R["leakage_check"]["events_newer_than_prediction_time"] == 0
    ev = ev.withColumn("pos", F.row_number().over(W.partitionBy("session").orderBy("ts", "idx")) - 1)
    cnt = lambda t, name: F.sum((F.col("type") == t).cast("int")).alias(name)
    sf = ev.groupBy("session").agg(cnt(0, "s_clicks"), F.count("*").alias("s_len"), F.countDistinct("aid").alias("s_items"), (F.max("ts") - F.min("ts")).alias("s_dur"), cnt(1, "s_carts"), cnt(2, "s_orders"), F.max("ts").alias("t"))
    hf = ev.groupBy("session", F.col("aid").alias("cand")).agg(cnt(0, "h_clicks"), cnt(1, "h_carts"), cnt(2, "h_orders"), F.max("pos").alias("last_pos"), F.max("ts").alias("last_ts"))
    lab = spark.read.parquet(a.labels) if a.labels else None
    it = None
    if a.item_events:
        # item features come only from the period the matrices were built from; that period must end before the first event of the predicted week
        ie = spark.read.parquet(a.item_events)
        lo, hi = ie.agg(F.min("ts"), F.max("ts")).first()
        first_test = ev.agg(F.min("ts")).first()[0]
        R["item_feature_leakage_check"] = {"item_events": a.item_events, "period": [lo, hi], "first_event_of_predicted_week": first_test, "period_ends_before_predicted_week": hi < first_test}
        assert hi < first_test, "item features would read the label period"
        days = (hi - lo + 1) / 86400.0
        c = lambda t, since, name: F.sum(((F.col("type") == t) & (F.col("ts") > since)).cast("int")).alias(name)
        it = ie.groupBy(F.col("aid").alias("cand")).agg(c(0, lo - 1, "n0"), c(1, lo - 1, "n1"), c(2, lo - 1, "n2"), c(0, hi - 7 * 86400, "it7_clicks"), c(1, hi - 7 * 86400, "it7_carts"),
                                                         c(2, hi - 7 * 86400, "it7_orders"), c(0, hi - 86400, "d1"))
        it = it.select("cand", (F.col("n0") / days).cast("float").alias("it_clicks_pd"), (F.col("n1") / days).cast("float").alias("it_carts_pd"), (F.col("n2") / days).cast("float").alias("it_orders_pd"),
                       "it7_clicks", "it7_carts", "it7_orders", (F.col("n2") / (F.col("n1") + 1)).cast("float").alias("it_cart2order"), (F.col("n1") / (F.col("n0") + 1)).cast("float").alias("it_click2cart"),
                       (7 * F.col("d1") / (F.col("it7_clicks") + 1)).cast("float").alias("it_trend"))
        R["item_features"] = {"items": it.count(), "period_days": round(days, 3), "what": "per-day counts by type over the whole period, counts in its last 7 days, orders/(carts+1), carts/(clicks+1), 7 x last-day clicks / (last-7-day clicks + 1)"}
    R["tables"] = {}
    for lst in ("clicks", "buys"):
        t0 = time.time()
        d = spark.read.parquet(f"{a.root}/{lst}").filter(F.col("rk") < a.k).join(sf, "session").join(hf, ["session", "cand"], "left")
        extra = "g_last" in d.columns
        if it is not None:
            d = d.join(F.broadcast(it), "cand", "left").fillna(0, ITEM)
        if extra:
            d = d.fillna(0, LAST).fillna(a.depth + 1, ["g_lastrank", "c_lastrank", "b_lastrank"])
        own = (F.col("g_cnt") > 0) if lst == "clicks" else ((F.col("c_cnt") > 0) | (F.col("b_cnt") > 0))
        d = (d.withColumn("in_hist", F.col("hist_rk").isNotNull().cast("int"))
              .withColumn("ev_since", F.when(F.col("last_pos").isNull(), -1).otherwise(F.col("s_len") - 1 - F.col("last_pos")))
              .withColumn("sec_since", F.when(F.col("last_ts").isNull(), -1).otherwise(F.col("t") - F.col("last_ts")))
              .fillna(0, SCORES + ["g_cnt", "c_cnt", "b_cnt", "hist_score", "h_clicks", "h_carts", "h_orders"]).fillna(-1, ["hist_rk"]).fillna(a.depth + 1, ["g_minrank", "c_minrank"])
              .withColumn("tier", F.when(F.col("in_hist") == 1, 0).when(own, 1).otherwise(2)).drop("last_pos", "last_ts"))
        # scale-free versions of every score: share of the session's largest value, and rank inside the session's candidate list
        w = W.partitionBy("session")
        for c in SCORES + (LAST if extra else []):
            mx = F.max(c).over(w)
            d = d.withColumn(f"{c}_ratio", F.when(mx > 0, F.col(c) / mx).otherwise(0.0).cast("float"))
        for c in RANKED:
            d = d.withColumn(f"{c}_rank", (F.size(F.filter(F.collect_list(c).over(w), above(c))) + 1).cast("short"))
        ys = []
        if lab is not None:
            for t in TYPES:
                if LIST_OF[t] == lst:
                    y = lab.filter(F.col("type") == t).select("session", F.col("aid").alias("cand"), F.lit(1).alias(f"y_{t}"))
                    d = d.join(y, ["session", "cand"], "left").fillna(0, [f"y_{t}"]); ys.append(f"y_{t}")
        d.write.mode("overwrite").parquet(f"{a.features}/{lst}")
        o = spark.read.parquet(f"{a.features}/{lst}")
        s = o.agg(F.count("*").alias("rows"), F.countDistinct("session").alias("sessions"), *[F.sum(y).alias(y) for y in ys]).first().asDict()
        assert s["rows"] == s["sessions"] * a.k == R["leakage_check"]["sessions"] * a.k, s
        for y in ys:
            s[f"sessions_with_{y}"] = o.filter(F.col(y) == 1).select("session").distinct().count()
        s["columns"] = o.columns; s["wall_s"] = round(time.time() - t0)
        R["tables"][lst] = s


def assemble(d, variant):
    from pyspark.ml.feature import VectorAssembler
    return VectorAssembler(inputCols=FEATS[variant], outputCol="features", handleInvalid="keep").transform(d)


def train():
    from pyspark.ml.classification import GBTClassifier
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    y, cols = f"y_{a.target}", FEATS[a.variant]
    d = spark.read.parquet(f"{a.features}/{LIST_OF[a.target]}").select("session", y, *cols)
    pos = d.filter(F.col(y) == 1).select("session").distinct()
    n_pos_sessions = pos.count()
    # sessions without a positive among the candidates are dropped; all positives kept, negatives sampled
    neg_frac = min(1.0, a.neg_per_session / (a.k - 1))
    per_session = 1 + a.neg_per_session
    sess_frac = min(1.0, a.max_rows / (0.95 * n_pos_sessions * per_session))
    h = F.pmod(F.xxhash64("session"), F.lit(100000))
    d = d.join(F.broadcast(pos), "session", "semi").withColumn("h", h)
    tr = d.filter((F.col("h") % 100 >= 5) & (F.col("h") < sess_frac * 100000)).filter((F.col(y) == 1) | (F.rand(42) < neg_frac))
    tr = assemble(tr, a.variant).select("features", F.col(y).cast("double").alias("label")).repartition(a.partitions).persist()
    n, npos = tr.count(), tr.filter("label = 1").count()
    va = assemble(d.filter((F.col("h") % 100 < 5) & (F.col("h") < 20000)), a.variant).select("features", F.col(y).cast("double").alias("label")).persist()
    t0 = time.time()
    m = GBTClassifier(featuresCol="features", labelCol="label", maxIter=a.max_iter, maxDepth=a.max_depth, stepSize=0.1, subsamplingRate=0.8, maxBins=64, seed=42).fit(tr)
    fit_s = time.time() - t0
    m.write().overwrite().save(a.model)
    auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC").evaluate(m.transform(va))
    imp = sorted(zip(cols, [float(x) for x in m.featureImportances.toArray()]), key=lambda x: -x[1])
    R.update({"target": a.target, "variant": a.variant, "features": cols, "sessions_with_positive": n_pos_sessions, "session_sample_fraction": round(sess_frac, 5),
              "negative_sampling": {"kept_fraction_of_negatives": round(neg_frac, 4), "target_negatives_per_session": a.neg_per_session},
              "train_rows": n, "train_positives": npos, "train_negatives": n - npos, "negatives_per_positive": round((n - npos) / npos, 3),
              "params": {"maxIter": a.max_iter, "maxDepth": a.max_depth, "stepSize": 0.1, "subsamplingRate": 0.8, "maxBins": 64, "seed": 42},
              "fit_s": round(fit_s, 1), "trees": len(m.trees), "holdout": {"rows": va.count(), "what": "5% of the sessions, never used for fitting, all candidates (no negative sampling)", "auc": round(auc, 5)},
              "feature_importance": [{"feature": f, "importance": round(v, 5)} for f, v in imp], "model": a.model})


def score():
    from pyspark.ml.classification import GBTClassificationModel
    from pyspark.ml.functions import vector_to_array
    R["scored"] = []
    for spec in a.models:
        target, variant, path = spec.split(":", 2)
        t0 = time.time()
        d = assemble(spark.read.parquet(f"{a.features}/{LIST_OF[target]}").select("session", "cand", *FEATS[variant]), variant)
        p = GBTClassificationModel.load(path).transform(d).select("session", "cand", "rk", vector_to_array("probability")[1].alias("p"))
        top = (p.groupBy("session").agg(F.sort_array(F.collect_list(F.struct((-F.col("p")).alias("n"), "rk", "cand"))).alias("l"))
                .select("session", F.concat_ws(" ", F.transform(F.slice("l", 1, 20), lambda x: x["cand"].cast("string"))).alias("labels")))
        out = f"{a.out}/{variant}/{target}"
        top.coalesce(8).write.mode("overwrite").parquet(out)
        R["scored"].append({"target": target, "variant": variant, "model": path, "out": out, "sessions": spark.read.parquet(out).count(), "wall_s": round(time.time() - t0)})


{"features": features, "train": train, "score": score}[a.mode]()
R["wall_s"] = round(time.time() - t_run)
print("RESULT_JSON " + json.dumps(R))
spark.stop()
