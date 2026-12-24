import polars as pl

LONG, B2B_BONUS, CHUNK = 20, 0.1, 50_000
TYPE_MULT = {0: 1, 1: 6, 2: 3}
LOG_START = {"clicks": 0.1, "buys": 0.5}
B2B_OFFSET = 1_000_000


def popular(binned, hb_hi, hours, k):
    """binned: hb (hour bin), aid, buy, n. Most frequent items in the `hours` bins before hb_hi: {"clicks": [...], "buys": [...]}."""
    w = binned.filter((pl.col("hb") >= hb_hi - hours) & (pl.col("hb") < hb_hi))
    top = lambda d: d.group_by("aid").agg(pl.col("n").sum()).sort(["n", "aid"], descending=[True, False]).head(k)["aid"].to_list()
    return {"clicks": top(w.filter(~pl.col("buy"))), "buys": top(w.filter(pl.col("buy")))}


def history(ev, kind):
    """Per session and item: recency-weighted score, first position, recency rank rk (0 = newest), bought flag and rank among bought items."""
    lo = LOG_START[kind]
    e = ev.sort(["session", "ts", "idx"]).with_columns(pl.int_range(pl.len()).over("session").alias("pos"), pl.len().over("session").alias("n"))
    frac = pl.when(pl.col("n") > 1).then(pl.col("pos") / (pl.col("n") - 1)).otherwise(0.0)
    mult = pl.col("type").replace_strict(TYPE_MULT, return_dtype=pl.Float64)
    h = e.group_by("session", "aid").agg(((2.0 ** (lo + (1 - lo) * frac) - 1) * mult).sum().alias("score"), pl.col("pos").min().alias("first"),
                                         pl.col("pos").max().alias("last"), pl.col("pos").filter(pl.col("type") > 0).max().alias("last_buy"))
    return h.with_columns(pl.len().over("session").alias("u"), (pl.col("last").rank("ordinal", descending=True).over("session") - 1).cast(pl.Int64).alias("rk"),
                          (pl.col("last_buy").rank("ordinal", descending=True).over("session") - 1).cast(pl.Int64).alias("brk"))


def candidates(ev, kind, nb, pop, k=20, b2b=None, hist_score=True, nb_score="count", chunk=CHUNK):
    """Candidate ReRank rules (Chris Deotte's notebook) as ordered lists of k. Yields (session, cand, rk) and the pool size per session.

    kind "clicks": sessions with >= 20 distinct items -> scored history; otherwise history (newest first) + neighbours of all history items.
    kind "buys": the same with nb, plus b2b neighbours of carted/ordered history items (a 0.1 bonus per occurrence in the >= 20 branch).
    nb, b2b: aid, aid_b, w, rank. Neighbours are ordered by how many history items list them (nb_score "count") or by summed w ("weight");
    ties by first appearance. The list is then filled with pop (most popular first). For k > 20 neighbours follow the scored history.
    """
    h_all = history(ev, kind)
    ids_all = h_all["session"].unique().sort()
    c_of = pl.lit(1.0) if nb_score == "count" else pl.col("w").cast(pl.Float64)
    pop_df = pl.DataFrame({"cand": pop, "s2": list(range(len(pop)))}, schema={"cand": pl.Int32, "s2": pl.Int64}).with_columns(pl.lit(2, pl.Int8).alias("tier"), pl.lit(0.0).alias("s1"))
    cols = ["session", "cand", "tier", "s1", "s2"]
    for i in range(0, len(ids_all), chunk):
        ids = ids_all[i:i + chunk]; h = h_all.filter(pl.col("session").is_in(ids.implode()))
        is_long = (pl.col("u") >= LONG) if hist_score else pl.lit(False)
        t0 = [h.select("session", pl.col("aid").alias("cand"), pl.when(is_long).then(pl.col("score")).otherwise(0.0).alias("s1"),
                       pl.when(is_long).then(pl.col("first")).otherwise(pl.col("rk")).cast(pl.Int64).alias("s2"))]
        t1 = [h.join(nb, on="aid", how="inner").select("session", pl.col("aid_b").alias("cand"), c_of.alias("s1"), (pl.col("rk") * 1000 + pl.col("rank")).cast(pl.Int64).alias("s2"))]
        if kind == "buys" and b2b is not None:
            hb = h.filter(pl.col("brk").is_not_null()).join(b2b, on="aid", how="inner").with_columns((B2B_OFFSET + pl.col("brk") * 1000 + pl.col("rank")).cast(pl.Int64).alias("s2"))
            t1.append(hb.select("session", pl.col("aid_b").alias("cand"), c_of.alias("s1"), "s2"))
            if hist_score:
                t0.append(hb.filter(pl.col("u") >= LONG).select("session", pl.col("aid_b").alias("cand"), pl.lit(B2B_BONUS).alias("s1"), "s2"))
        agg = lambda parts, tier: pl.concat(parts).group_by("session", "cand").agg(pl.col("s1").sum(), pl.col("s2").min()).with_columns(pl.lit(tier, pl.Int8).alias("tier")).select(cols)
        t0, t1 = agg(t0, 0), agg(t1, 1)
        t1 = t1.join(t0.select("session", "cand"), on=["session", "cand"], how="anti")
        t2 = pl.DataFrame({"session": ids}, schema={"session": pl.Int32}).join(pop_df, how="cross").select(cols)
        t2 = t2.join(t0.select("session", "cand"), on=["session", "cand"], how="anti").join(t1.select("session", "cand"), on=["session", "cand"], how="anti")
        pool = pl.concat([t0.select("session"), t1.select("session")]).group_by("session").len()
        allc = pl.concat([t0, t1, t2]).sort(["session", "tier", "s1", "s2", "cand"], descending=[False, False, True, False, False])
        yield allc.with_columns(pl.int_range(pl.len()).over("session").alias("rk")).filter(pl.col("rk") < k).select("session", "cand", "rk"), pool


def recommend(ev, kind, nb, pop, k=20, **kw):
    """session, labels (k items, space separated)."""
    return pl.concat([top.sort(["session", "rk"]).group_by("session", maintain_order=True).agg(pl.col("cand").cast(pl.Utf8).str.join(" ").alias("labels"))
                      for top, _ in candidates(ev, kind, nb, pop, k, **kw)])
