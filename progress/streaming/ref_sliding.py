from collections import Counter
import polars as pl

W, H = 30, 86400


def session_pairs(evs):
    out = []
    for j in range(len(evs)):
        aj, tj = evs[j]
        for i in range(max(0, j - W), j):
            ai, ti = evs[i]
            if ai != aj and tj - ti <= H:
                out.append((ai, aj))
                out.append((aj, ai))
    return out


def ref_counts(df):
    c = Counter()
    df = df.sort(["session", "ts", "idx"])
    for _, g in df.group_by("session", maintain_order=True):
        c.update(session_pairs(list(zip(g["aid"].to_list(), g["ts"].to_list()))))
    return c


def ref_frame(df):
    c = ref_counts(df)
    return pl.DataFrame({"aid_a": [k[0] for k in c], "aid_b": [k[1] for k in c], "n_ref": list(c.values())},
                        schema={"aid_a": pl.Int32, "aid_b": pl.Int32, "n_ref": pl.Int64})
