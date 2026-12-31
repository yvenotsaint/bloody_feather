#!/usr/bin/env python3
"""Real-data suite for bloody_feather on MOEX FORTS orderlog CSVs.

For each day: converts CSV -> Feather and compares every column with the source
Parquet oracle (pyarrow); checks byte-identical output across -j 1 / -j 10;
checks --compress zstd values; checks stdin '-' / stdout '-' paths.

Setup (once):
  unzip MOEX_orderlog_CR_CNYRUBF_202607.zip '.../CRU6/2026070*.parquet' -d /tmp/moex_orderlog
  parquet_to_csv each to /tmp/moex_orderlog/csv/CRU6_YYYYMMDD.csv
  write /tmp/moex_orderlog/moex.schema (see repo SPEC M3/M4/M5 notes)
"""import subprocess, os, sys, time, json, hashlib
import pyarrow.parquet as pq
import pyarrow.feather as pf

BIN = os.environ.get("C2F", "/tmp/c2f/bloody_feather")
CSV = os.environ.get("MOEX_CSV", "/tmp/moex_orderlog/csv")
PAR = os.environ.get("MOEX_PARQUET", "/tmp/moex_orderlog/MOEX_orderlog_CR_CNYRUBF_202607/CRU6")
SCHEMA = os.environ.get("MOEX_SCHEMA", "/tmp/moex_orderlog/moex.schema")
NAMES = "SYMBOL,SYSTEM,TYPE,MOMENT,ID,ACTION,PRICE,VOLUME,ID_DEAL,PRICE_DEAL"
DAYS = ["20260701", "20260702", "20260706", "20260707"]

def run(args):
    r = subprocess.run([BIN] + args, capture_output=True, text=True)
    return r

fails = 0
for d in DAYS:
    src_csv = f"{CSV}/CRU6_{d}.csv"
    src_par = f"{PAR}/{d}.parquet"
    out = f"/tmp/moex_orderlog/out_{d}.feather"
    # 1) conversion with dictionary columns + schema
    t0 = time.time()
    r = run(["--force", "--quiet", "--stats", "--names", NAMES, "--schema", SCHEMA, "-j", "10", src_csv, out])
    dt = time.time() - t0
    if r.returncode != 0:
        print("FAIL convert", d, r.stderr[:200]); fails += 1; continue
    st = json.loads(r.stderr.strip().splitlines()[-1])
    par = pq.read_table(src_par)
    got = pf.read_table(out)
    exact = all(got.column(i).to_pylist() == par.column(i).to_pylist() for i in range(par.num_columns))
    size_mb = os.path.getsize(out) / 1e6
    in_mb = os.path.getsize(src_csv) / 1e6
    print(f"day {d}: {par.num_rows} rows  {in_mb:.0f}MB -> {size_mb:.0f}MB  {st['elapsed_us']/1000:.0f}ms  {in_mb/(st['elapsed_us']/1e6):.0f} MB/s  oracle={'EXACT' if exact else 'MISMATCH'}")
    if not exact: fails += 1

    # 2) determinism across -j 1 / -j 10
    out1 = f"/tmp/moex_orderlog/out_{d}_j1.feather"
    r1 = run(["--force", "--quiet", "--names", NAMES, "--schema", SCHEMA, "-j", "1", src_csv, out1])
    h1 = hashlib.sha256(open(out1, "rb").read()).hexdigest()
    h10 = hashlib.sha256(open(out, "rb").read()).hexdigest()
    print(f"  determinism j1==j10: {'EXACT' if h1 == h10 else 'MISMATCH'}")
    if h1 != h10: fails += 1
    os.remove(out1)

    # 3) zstd compressed equals uncompressed values
    outz = f"/tmp/moex_orderlog/out_{d}_z.feather"
    rz = run(["--force", "--quiet", "--names", NAMES, "--schema", SCHEMA, "-j", "10", "--compress", "zstd", src_csv, outz])
    gz = pf.read_table(outz)
    okz = all(gz.column(i).to_pylist() == par.column(i).to_pylist() for i in range(par.num_columns))
    print(f"  zstd: {os.path.getsize(outz)/1e6:.0f}MB ({size_mb/os.path.getsize(outz)*1e6:.1f}x) oracle={'EXACT' if okz else 'MISMATCH'}")
    if not okz: fails += 1
    os.remove(outz)

    # 4) stdin -> stdout conversion equals normal (on a slice for speed: 100k rows)
    slice_csv = f"/tmp/moex_orderlog/slice_{d}.csv"
    if not os.path.exists(slice_csv):
        with open(src_csv, "rb") as f, open(slice_csv, "wb") as g:
            g.write(f.read(4_000_000))
        # trim to last complete line
        data = open(slice_csv, "rb").read()
        cut = data.rfind(b"\n")
        open(slice_csv, "wb").write(data[:cut+1])
    rs = run(["--force", "--quiet", "--names", NAMES, "--schema", SCHEMA, slice_csv, f"/tmp/moex_orderlog/s_{(d)}.feather"])
    rsi = run(["--force", "--quiet", "--names", NAMES, "--schema", SCHEMA, "-", f"/tmp/moex_orderlog/si_{d}.feather"]) if False else None
    with open(slice_csv, "rb") as fin:
        p = subprocess.run([BIN, "--force", "--quiet", "--names", NAMES, "--schema", SCHEMA, "-", f"/tmp/moex_orderlog/si_{d}.feather"], stdin=fin, capture_output=True)
    with open(slice_csv, "rb") as fin:
        p2 = subprocess.run([BIN, "--force", "--quiet", "--names", NAMES, "--schema", SCHEMA, slice_csv, "-"], stdin=subprocess.DEVNULL, stdout=open(f"/tmp/moex_orderlog/so_{d}.feather", "wb"), stderr=subprocess.PIPE)
    same = (open(f"/tmp/moex_orderlog/s_{d}.feather","rb").read() == open(f"/tmp/moex_orderlog/si_{d}.feather","rb").read()
            == open(f"/tmp/moex_orderlog/so_{d}.feather","rb").read())
    print(f"  stdin/stdout roundtrip identical: {'EXACT' if same else 'MISMATCH'}")
    if not same: fails += 1
    for f in [f"/tmp/moex_orderlog/s_{d}.feather", f"/tmp/moex_orderlog/si_{d}.feather", f"/tmp/moex_orderlog/so_{d}.feather"]:
        os.remove(f)

    if d != "20260706":
        os.remove(out)

print("FAILS:", fails)
sys.exit(1 if fails else 0)
