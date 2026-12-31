# bloody_feather

**A fast, small CSV → Apache Arrow IPC (Feather v2) converter written in [Blood](https://github.com/anomalyco/blood).**

`bloody_feather` turns CSV/TSV files into Feather v2 files that pandas, Polars, DuckDB, Arrow,
and pyarrow read directly. It is a single native binary: no runtime, no dependencies, no
Python, no JVM.

## Highlights

- **Fast.** ~0.68 GB/s single-threaded and ~2.3 GB/s on 8 cores on synthetic data; up to 0.86 GB/s
  on real MOEX FORTS orderlog CSVs (multi-threaded), with zero-copy field handling and a
  persistent worker pool fed by an incremental chunk scanner.
- **Small.** 393 KiB release binary (`-Oz`), ~3.5 ms process startup.
- **Typed.** Sampled type inference for `Null`, `Boolean`, `Int64`, `UInt64`, `Float64`,
  `Utf8`/`LargeUtf8`; explicit `Date32`, `Timestamp(unit[, tz])`, `Decimal128(precision, scale)`,
  and `Dictionary<Int32, Utf8>` via `-t`/`--schema`.
- **Parallel & deterministic.** Chunked worker threads; output is byte-identical regardless of
  `--threads`.
- **Safe by construction.** Atomic output (temp file + rename), full validation, precise
  `file:line`/row diagnostics, never silently drops a cell.
- **Compression.** Optional zstd or lz4 Arrow IPC body compression (7.9× on orderlog data).
- **Streaming.** `-` for stdin input and stdout output.

## Install

### Prebuilt binaries

Download from [Releases](https://github.com/yvenotsaint/bloody_feather/releases), mark it
executable, and run it:

```sh
# Linux x86-64 (glibc 2.27+, 400 KiB; -o3 speed build 639 KiB)
chmod +x bloody_feather-linux-x86_64
./bloody_feather-linux-x86_64 --version

# macOS arm64 (393 KiB; -o3 speed build 602 KiB)
chmod +x bloody_feather-macos-arm64
./bloody_feather-macos-arm64 --version
```

Each release also ships `*-o3` builds (`--opt 3`) for maximum throughput, plus `SHA256SUMS`
and per-asset `.sha256` files.

### Build from source

Requires [Blood](https://github.com/anomalyco/blood) 0.0.28+ and Clang 16+
(macOS 15+ arm64, Linux x86-64/arm64 — the source builds on all three).

```sh
curl -fsSL https://blood-lang.org/install.sh | sh
export PATH="$HOME/.blood/bin:$PATH"

git clone https://github.com/yvenotsaint/bloody_feather.git
cd bloody_feather
blood build --release --opt z --lto full --strip-blame -o bloody_feather
./bloody_feather --version
```

For maximum speed use `--opt 3` instead of `--opt z` (602 KiB vs 393 KiB, ~1.6× faster on 8 cores).

## Quick start

```sh
bloody_feather data.csv                 # -> data.feather
bloody_feather data.csv out.feather -j 8
bloody_feather --tsv data.tsv
cat data.csv | bloody_feather - out.feather
bloody_feather data.csv - > data.feather
bloody_feather --compress zstd data.csv data.feather
```

## Usage

```
bloody_feather [OPTIONS] <INPUT.csv> [OUTPUT.feather]
```

| Option | Meaning |
|---|---|
| `-d, --delimiter CHAR` | field delimiter (default `,`) |
| `-q, --quote CHAR` | quote character (default `"`) |
| `--tsv` | shorthand for a tab delimiter |
| `-H, --no-headers` | first row is data; columns are named `column_1…column_N` |
| `--names a,b,c` | explicit column names (first row stays data) |
| `--strict` | reject blank lines, ragged rows and bare quotes |
| `--keep-bom` | keep a leading UTF-8 BOM as data (default: strip) |
| `--row-group-size N` | rows per record batch (default 65536) |
| `-j, --threads N` | worker threads (0 = auto: online CPUs, capped at 32; 1 = serial) |
| `--memory-budget BYTES` | cap in-flight chunk working memory (default 512M; min 8M; K/M/G suffixes) |
| `--infer-rows N` | rows sampled for type inference (default 1024; 0 = all Utf8) |
| `-t, --type COL=TYPE` | override a column type (repeatable; COL is a name or 1-based number) |
| `--schema FILE` | column schema file, one `name:TYPE` per line |
| `--null-marker STR` | extra text treated as null (repeatable; empty is always null) |
| `--compress CODEC` | compress record-batch body buffers: `zstd` or `lz4` (default: none) |
| `--force` | overwrite OUTPUT when it exists |
| `--durable` | fsync output and parent directory before exit |
| `--stats` | print JSON statistics to stderr |
| `--quiet` | suppress the summary line |

`INPUT` or `OUTPUT` may be `-` (stdin spooled to a scratch file; stdout receives the file).

Exit codes: `0` ok, `1` I/O, `2` usage, `3` malformed CSV, `4` type/schema, `5` output exists.

### Column types

Inference produces `Null`, `Boolean`, `Int64`, `UInt64`, `Float64`, `Utf8` (or `LargeUtf8` if
forced). Explicit types via `-t COL=TYPE` or `--schema file`:

```
Null | Boolean | Int64 | UInt64 | Float64 | Utf8 | LargeUtf8
Date32
Timestamp(s | ms | us | ns [, timezone])
Decimal128(precision, scale)
Dictionary<Int32, Utf8>
```

Example `--schema` file:

```
# MOEX FORTS orderlog
SYMBOL:Dictionary<Int32,Utf8>
SYSTEM:Utf8
TYPE:Dictionary<Int32,Utf8>
MOMENT:Int64
ID:Int64
ACTION:Int64
PRICE:Float64
VOLUME:Int64
ID_DEAL:Int64
PRICE_DEAL:Float64
```

Value rules: unquoted empty field = null; a quoted empty string `""` is an empty string;
`--null-marker` text is null; a non-conforming value fails with exit 4 naming the data row and
column.

## Performance

Release build `-Oz --lto full --strip-blame`, warm page cache.

**Linux x86-64** (AMD Ryzen 9 7950X, 32 threads):

| Workload | Threads | Time | Throughput |
|---|---|---|---|
| 80.6 MB synthetic, 1M rows × 10 mixed cols | 1 | 172 ms | 468 MB/s |
| 80.6 MB synthetic | 8 | 90 ms | 897 MB/s |
| MOEX orderlog CRU6 447 MB, 6.36M rows × 10 cols | 1 | 1.73 s | 257 MB/s |
| MOEX orderlog CRU6 447 MB | 8 | 0.90 s | **495 MB/s** |

| Metric | Value |
|---|---|
| Binary (`-Oz --lto full --strip-blame`) | **400 KiB** |
| Binary (`-O3 --lto full --strip-blame`) | 639 KiB |
| Startup (`--version`) | **0.34 ms** |
| 557 B CSV end-to-end | **0.48 ms** |
| `--compress zstd` on 447 MB orderlog | 440 MB → **56.4 MB** (7.9×) |
| RSS, 447 MB orderlog | 437 MiB serial / 641 MiB at 10 threads |

With the `-O3` build on the same machine: 80.6 MB synthetic 140 ms at 1 thread (577 MB/s) and
86 ms at 4 threads (938 MB/s); orderlog 1.46 s serial and 0.84 s at 8 threads (529 MB/s).

**macOS arm64** (Apple arm64, 10 logical CPUs):

| Workload | Threads | Time | Throughput |
|---|---|---|---|
| 80.6 MB synthetic, 1M rows × 10 mixed cols | 1 | 186 ms | 435 MB/s |
| 80.6 MB synthetic | 8 | 42 ms | **1,932 MB/s** |
| MOEX orderlog CRU6 447 MB, 6.36M rows × 10 cols | 1 | 2.01 s | 223 MB/s |
| MOEX orderlog CRU6 447 MB | 10 | 0.88 s | 506 MB/s |

| Metric | Value |
|---|---|
| Binary (`-Oz --lto full --strip-blame`) | **393 KiB** |
| Binary (`-O3 --lto full --strip-blame`) | 602 KiB |
| Startup (`--version`) | 3.6 ms |
| 557 B CSV end-to-end | 4.2 ms |
| `--compress zstd` on 447 MB orderlog | 440 MB → **56.4 MB** (7.9×) |
| `--compress lz4` on 447 MB orderlog | 440 MB → 104.1 MB (4.3×) |

With the `-O3` build on the same machine: 80.6 MB synthetic 118 ms at 1 thread (683 MB/s),
35 ms at 8 threads (2,278 MB/s); orderlog 1.17 s serial and 0.52 s at 10 threads (858 MB/s).

RSS: the main thread maps the whole input; workers read their chunks with `pread`, so resident
memory no longer multiplies per worker: 105 MiB serial / 285 MiB at `-j 10` for the 80.6 MB
file; 437 MiB serial / 615 MiB at `-j 10` for the 447 MB orderlog; 1.9 MB for a tiny file.

## Validation

- 83 unit and round-trip tests (`blood test`), `blood check`, `blood lint` (0 findings).
- **Real-data oracle**: MOEX FORTS July 2026 orderlog (CRU6, 4 days, 22.3M rows) — every column
  of every day compares **exactly** against the source Parquet (`pyarrow`); output is
  byte-identical across `-j 1` and `-j 10`; stdin/stdout output matches file output.
- Output verified readable by `pyarrow` 14/27 for every type, including dictionary columns,
  zstd/lz4 compressed bodies, header-only files and multi-batch files (34/34 Linux checks).

## Limits

- The main thread `mmap`s the input whole (workers read chunks with `pread`), so RSS still
  tracks input size; there is no bounded-memory file streaming yet.
- `Utf8` columns are limited to 2 GiB of text per column (per-batch offsets); multi-GB **files**
  work, a single >2 GiB text column does not.
- Nested Arrow types (`List`, `Struct`, `Map`), `Time32`/`Time64`, `Float16`, and compressed
  dictionary deltas are not supported.
- Type inference samples the first 1024 rows; a later non-conforming value is an error (exit 4)
  telling you to pass `-t COL=Utf8` or `--infer-rows 0`.

## Development

```sh
blood check                # typecheck + ownership
blood lint                 # soundness/style/dead-code lints
blood test                 # 83 tests
blood build --release --opt z --lto full --strip-blame -o bloody_feather
```

- `SPEC.md` — full specification and implementation history (M0–M6) with measurements.
- `tools/pgo.sh` — PGO build recipe (`OPT=3` speed or `OPT=z` size).
- `tools/moex_suite.py` — real-data suite on MOEX orderlog CSVs vs source Parquet.

## License

MIT — see [LICENSE](LICENSE).
