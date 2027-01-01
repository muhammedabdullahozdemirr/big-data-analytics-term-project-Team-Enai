import sys, io, time, subprocess, json
import polars as pl, pyarrow as pa, pyarrow.parquet as pq

ZIP = sys.argv[1]; MEMBER = sys.argv[2]; OUT = sys.argv[3]
CHUNK_LINES = 150_000
TYPE_MAP = {"clicks": 0, "carts": 1, "orders": 2}
SCHEMA = pa.schema([("session", pa.int32()), ("aid", pa.int32()), ("ts", pa.int32()), ("type", pa.int8()), ("idx", pa.int16())])

def convert(buf):
    df = pl.read_ndjson(io.BytesIO(buf), schema={"session": pl.Int64, "events": pl.List(pl.Struct({"aid": pl.Int64, "ts": pl.Int64, "type": pl.Utf8}))})
    return (df.with_columns(pl.int_ranges(pl.col("events").list.len()).alias("idx")).explode("events", "idx").unnest("events")
            .select(pl.col("session").cast(pl.Int32), pl.col("aid").cast(pl.Int32),
                    (pl.col("ts") // 1000).cast(pl.Int32),
                    pl.col("type").replace_strict(TYPE_MAP, return_dtype=pl.Int8), pl.col("idx").cast(pl.Int16)))

t0 = time.time()
cmd = ["cat", ZIP] if ZIP.endswith(".jsonl") else ["unzip", "-p", ZIP, MEMBER]
proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, bufsize=1 << 24)
writer = pq.ParquetWriter(OUT, SCHEMA, compression="zstd")
lines, rows, sessions, buf = 0, 0, 0, []
for line in proc.stdout:
    buf.append(line); lines += 1
    if len(buf) >= CHUNK_LINES:
        d = convert(b"".join(buf)); writer.write_table(d.to_arrow().cast(SCHEMA)); rows += d.height; sessions += CHUNK_LINES; buf = []
        print(f"  {sessions:>10,} sessions  {rows:>12,} events  {time.time()-t0:7.1f}s", flush=True)
if buf:
    d = convert(b"".join(buf)); writer.write_table(d.to_arrow().cast(SCHEMA)); rows += d.height; sessions += len(buf)
writer.close(); proc.wait()
el = time.time() - t0
print(json.dumps({"member": MEMBER, "sessions": sessions, "events": rows, "seconds": round(el, 1)}))
