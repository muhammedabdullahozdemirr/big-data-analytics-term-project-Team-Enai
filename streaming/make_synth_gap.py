import sys
import polars as pl

T, D = 1661119200, 86400
rows = [(1, 1, T, 0, 0), (1, 2, T + D, 0, 1), (1, 3, T + 3 * D, 0, 2), (3, 5, T + 100, 0, 0), (3, 6, T + 2 * D, 0, 1),
        (4, 7, T + 200, 0, 0), (4, 8, T + 200 + D + 1, 0, 1)]
rows += [(2, 100 + k, T + k * 21600, 0, k) for k in range(17)]
pl.DataFrame(rows, schema={"session": pl.Int32, "aid": pl.Int32, "ts": pl.Int32, "type": pl.Int8, "idx": pl.Int16}, orient="row").write_parquet(sys.argv[1])
