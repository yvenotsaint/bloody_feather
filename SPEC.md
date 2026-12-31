# bloody_feather — Specification

**Status:** draft v0.1 · **Language:** Blood 0.0.28 · **Platforms:** macOS 15+ arm64, Linux x86-64 (glibc 2.27+)

A single-binary CLI that converts CSV/TSV into an Apache Arrow IPC file (Feather v2), designed
first for throughput, then for latency, then for binary size and memory footprint.

---

## 1. Goals

| # | Goal | Measure |
|---|---|---|
| G1 | Maximum throughput on large files | ≥ 1.5 GB/s single core, ≥ 4 GB/s on 8 cores (NVMe, warm page cache) |
| G2 | Lowest latency on small files / startup | ≤ 5 ms wall time for a 1 KiB file end-to-end; ≤ 2 ms process start-to-first-byte |
| G3 | Minimal output size | Feather file within 1% of `pyarrow.feather.write_feather` for the same input and options |
| G4 | Minimal binary size | release binary ≤ 400 KiB stripped; working set ≤ 4 × input size |
| G5 | Zero silent corruption | every accepted row is represented exactly; malformed input fails with file:line:col |

Non-goals: reading Feather, nested Arrow types beyond flat columns, remote I/O, multi-file merge,
schema inference from >1 sample pass, Windows.

## 2. Scope

### 2.1 In scope

- Flat CSV/TSV/DSV → Feather v2 file (Arrow IPC File Format, little-endian, V5 metadata).
- Delimiter, quote, header, null-marker, encoding (UTF-8/ASCII), BOM handling options.
- Column type inference per column with explicit schema override.
- Arrow types: `Null`, `Boolean`, `Int64`, `UInt64`, `Float64`, `Utf8`, `LargeUtf8`,
  `Timestamp(unit, tz?)`, `Date32`, `Decimal128(precision, scale)` (opt-in), `Dictionary<Int32, Utf8>` (opt-in).
- Row batches of 65,536 rows (tunable 1K–1M) written in a single streaming pass.
- Deterministic output: identical input + options ⇒ byte-identical Feather.

### 2.2 Out of scope (v1)

- **True stdin streaming**: in v1, INPUT `-` is spooled to an unnamed temp file (streamed copy,
  then mmap'd); M5 adds direct single-pass streaming when `--schema` or `-t` covers all columns.
- Compression of IPC body buffers (`--compress lz4|zstd`) is **off by default** and opt-in: it trades
  write throughput for output size. v1 ships uncompressed only; flag reserved.
- Nested/List/Struct/Map columns, dictionary delta batches, big-endian targets.

### 2.3 CLI surface

```
bloody_feather [OPTIONS] <INPUT.csv> [OUTPUT.feather]
# OUTPUT defaults to <INPUT>.feather; "-" means stdout.

  -d, --delimiter CHAR        field delimiter (default ',')
  -q, --quote CHAR            quote char (default '"')
      --tsv                   shorthand for -d '\t'
  -H, --no-headers            first row is data; names become column_1..column_N
      --names a,b,c           explicit column names
  -t, --type COL=TYPE         override inferred type (repeatable; TYPE as in §3.3)
      --schema FILE           column schema file (one `name:TYPE` per line; disables inference)
      --null-marker STR       value treated as null (repeatable; default: empty field only)
      --infer-rows N          rows sampled for type inference (default 1024; 0 disables:
                              all columns are Utf8 unless -t/--schema names a type)
      --row-group-size N      batch size in rows (default 65536)
      --strict                reject ragged rows (short rows) and bare quotes (default permissive)
      --keep-bom              keep a leading UTF-8 BOM as data (default: strip)
      --trace-arrow           embed schema metadata: `bloody_feather.source` (input file name) and
                              `bloody_feather.options` (normalized option string)
      --durable               fsync output and parent directory before reporting success
  -j, --threads N             worker threads (default: physical cores, max 32; 1 = serial)
      --memory-budget BYTES   cap working memory (default 512 MiB; minimum 8 MiB)
      --force                 overwrite existing output
      --quiet                 suppress the summary line
      --stats                 print JSON stats to stderr on exit
  -h, --help / -V, --version
```

`--names` and `-H` are mutually exclusive; without `-H` the first record supplies column names
(duplicate or empty names are renamed `column_N`, `column_N_2`, … deterministically and reported
once in `--stats`). `--names` does not consume a header row: the first record is data.

`--schema` format: UTF-8 text, one column per line `name:TYPE` (all columns are nullable, see
§3.4); `#` starts a comment. Column order must match the CSV header or `--names`.
Example:

```
id:UInt64
ts:Timestamp(ms,UTC)
amount:Decimal128(18,2)
note:Utf8
```

Exit codes: `0` ok, `1` I/O error, `2` usage error, `3` malformed CSV (message has line:col),
`4` type/schema error, `5` output exists without `--force`, `6` memory budget exceeded.

## 3. Data model

### 3.1 CSV dialect

- Records end at `\n`, `\r\n`, or bare `\r` outside quotes; quoted fields may contain any
  delimiter/CR/LF byte. Doubled quote inside a quoted field is one quote.
- Blank line (zero fields): skipped by default (not a data row); with `--strict` it is an error.
- Bare quote inside an unquoted field: permissive preserves it literally; `--strict` errors.
- **Ragged rows** against the declared width N (from header/`--names`/`--schema`):
  - fewer than N fields: padded with null fields (permissive); error exit 3 (strict);
  - more than N fields: error exit 3 in both modes — extra cells would be silently dropped,
    which the spec forbids.
- BOM at offset 0: stripped by default (`--keep-bom` keeps it as data in the first field).
- Field byte cap 16 MiB, fields per row cap 65,536 (`csv.Options` defaults); exceeding either
  fails with the corresponding `csv.Error` (exit 3).

### 3.2 Type inference (sampled)

Sampling is **one pass over the first `--infer-rows` records** (default 1024; `0` disables
inference, making every column without an override `Utf8`), parsed with the same SIMD scanner as
conversion. Every sampled field for a column is classified independently; nulls (empty field or
`--null-marker`) are neutral and never widen the type. The column's type is the **join** of the
non-null observations:

| Observations in the sample | Column type |
|---|---|
| none (all null / no rows sampled) | `Null` |
| only `Boolean` | `Boolean` |
| only `Int64` | `Int64` |
| only `UInt64` | `UInt64` |
| `Int64` + `UInt64` (no negative Int64 value) | `UInt64` |
| `Int64` + `UInt64` (some negative Int64 value) | `Float64` |
| any `Int64`/`UInt64` mixed with `Float64` | `Float64` |
| any `Utf8`, or `Boolean` mixed with a non-Boolean | `Utf8` |

Classification of a single field (first match wins):

- `Boolean`: `true` or `false`, ASCII case-insensitive.
- `Int64`: optional `+`/`-`, 1+ ASCII digits, fits i64.
- `UInt64`: 1+ ASCII digits with no sign, fits u64.
- `Float64`: optional sign, digits with optional `.` and/or exponent; `inf`, `infinity`, `nan`
  case-insensitive; also digit-only text that fits neither i64 nor u64.
- `Utf8`: everything else.

`Utf8` columns whose total data bytes exceed 2 GiB − 1 (the `i32` offset ceiling, Arrow
`Utf8` maximum) upgrade to `LargeUtf8` only when named explicitly (`--schema`/`-t` with
`LargeUtf8`); during inference the column stays `Utf8` and exceeding the limit is an error (exit 4)
telling the user to pass `-t col=LargeUtf8`.

Explicit types (`-t COL=TYPE` or `--schema`) override inference for that column; other columns
are still inferred. With an override, any data row whose field does not parse as `TYPE` is a type
error (exit 4) naming row, column, and value.

### 3.3 Explicit type grammar (`-t`, `--schema`)

```
TYPE := Null | Boolean | Int64 | UInt64 | Float64 | Utf8 | LargeUtf8
      | Date32
      | Timestamp(unit[, timezone])
      | Decimal128(precision, scale)
      | Dictionary<Int32, Utf8>
unit := s | ms | us | ns
```

Examples: `Timestamp(ms,UTC)`, `Timestamp(us)`, `Decimal128(18,2)`, `Dictionary<Int32,Utf8>`.

### 3.4 Arrow schema mapping

| Inferred / explicit | Arrow type | Column codec |
|---|---|---|
| Null | `Null` | row count only; no buffers |
| Boolean | `Boolean` | bit-packed LSB-first values; validity only if any null |
| Int64 | `Int64` | `i64` LE |
| UInt64 | `UInt64` | `u64` LE |
| Float64 | `Float64` | `f64` LE |
| Utf8 | `Utf8` | `i32` offsets + UTF-8 data |
| LargeUtf8 | `LargeUtf8` | `i64` offsets + UTF-8 data |
| Date32 | `Date32` | `i32` days since 1970-01-01; accepts `YYYY-MM-DD` |
| Timestamp | `Timestamp(unit, tz?)` | `i64` in unit; accepts `YYYY-MM-DD[T ]HH:MM:SS[.fff…][Z|±HH:MM]` |
| Decimal128 | `Decimal128(p,s)` | 16-byte little-endian two's-complement scaled integer |
| Dictionary<Int32,Utf8> | `Dictionary(Int32, Utf8)` | `i32` keys + shared Utf8 values; emitted as one dictionary batch before the first record batch |

Date32 and Timestamp parsing rules (v1): ISO-8601 only; naive timestamps are interpreted as UTC
when `[Z]`/offset is absent (timezone metadata is carried from the type parameter, `tz?` absent
for naive); fractional seconds beyond the unit precision are rejected; dates before 1970 are
negative days.

Nullability: **every column is nullable** in the schema (matches pyarrow's default when a null
exists and avoids a second pass to prove non-null). No `--non-null` in v1.

## 4. Architecture

```
┌──────────── INPUT ────────────┐
│ mmap (regular file)           │   stdin `-`: spool 1 MiB chunks to a temp file, then mmap
└──────────────┬────────────────┘
               │ raw bytes
┌──────────────▼────────────────┐
│ Sample + Plan                 │  first N rows via csv.Cursor.next_row; type lattice;
│                               │  arrow.Schema + per-column codecs
└──────────────┬────────────────┘
               │
┌──────────────▼────────────────┐
│ SpanScanner (SIMD, on demand) │  csv.index_rows_prefix over bounded windows
│                               │  yields ChunkSpan objects as workers need them
└──────────────┬────────────────┘
               │ chunk boundaries (no full-file prepass)
┌──────────────▼────────────────┐
│ Persistent worker pool        │  --threads workers spawned once, reuse builders
│  pread chunk → RowSink        │  csv.scan_rows → ColBuild (take/adopt buffers)
│  → serialized IPC message     │  → result ring (bounded, out-of-order slots)
└──────────────┬────────────────┘
               │ notify channel; results in input index order
┌──────────────▼────────────────┐
│ Writer (main thread)          │  drains ready ring slots strictly in index order
│ IpcStream.add_chunk           │  schema msg once, one RecordBatch msg per chunk
│                               │  record-block table in RAM (24 B/batch), footer at end
└──────────────┬────────────────┘
               │
        atomic rename → OUTPUT.feather
```

### 4.1 Pipeline (incremental scan, persistent pool, in-order writer)

The unit of parallel work is a **chunk** of at most `--row-group-size` CSV records (one Arrow
record batch). The main thread is the writer; workers are persistent and never joined per wave.

1. **Sample + plan (main thread).** Read the first `--infer-rows` records via
   `csv.Cursor.next_row` (borrowed `FieldSpan`s, zero copy), infer types, build the `arrow.Schema`
   and per-column codecs. Dictionary columns are collected in one `csv.scan_rows` pass
   (`build_dicts`). (`--schema`/`-t` overrides skip inference for those columns.)
2. **Incremental span scan (main thread, on demand).** `SpanScanner` indexes the data region
   with `csv.index_rows_prefix` one bounded window at a time (initial 256 KiB, adapts to ~2
   chunks of observed row width, max 8 MiB; a record wider than the window widens it). Each call
   returns the next `ChunkSpan`; spans are byte-identical to a single full-file index pass.
   Conversion starts as soon as the first span exists — there is no whole-file indexing prepass.
   Syntax errors are reported at global line/byte only after all earlier dispatched chunks have
   drained, so the first error in file order wins.
3. **Persistent worker pool.** `run_pool` spawns `min(--threads, 32, estimated chunks)` OS threads
   once (`std.sys.Thread.spawn`), each opening the input read-only and reading chunks with
   `pread` into one reusable buffer. Each worker owns a reusable `Vec<ColBuild>` and converts
   chunks with `convert_chunk_reuse`: `csv.scan_rows` into a `csv.RowSink`, then
   `ColBuild.take_raw()` moves buffers into the IPC message and `ColBuild.adopt_raw()` returns
   the same allocations (cleared, capacity kept) for the next chunk. No per-chunk allocation of
   builders or result vectors in steady state.
4. **Bounded reorder ring.** Workers publish `(idx, outcome)` into a shared
   `std.sync.Mutex<ChunkRing>` with `cap = min(2 × threads, 64)` slots indexed by `idx % cap`,
   then notify the writer through an unbounded `std.sync.Channel`. Dispatch stops when `cap`
   chunks are in flight or the next chunk's estimated working set (`4 × chunk bytes + 1 MiB`)
   would exceed `--memory-budget`. There are no wave barriers; a fast worker keeps pulling the
   next job while slower chunks finish.
5. **In-order writer (main thread).** The writer takes pending spans from the scanner, dispatches
   jobs, and drains ring slots strictly in `next_write` order as they become ready, calling
   `IpcStream.add_chunk` (in-memory result buffers are written straight to the `AtomicFile`).
   Byte layout therefore depends only on chunk boundaries, never on thread count/timing.
6. **Teardown and finalize.** On normal completion or the first failing chunk (translated to
   global coordinates), the writer closes the job channel, joins all workers, releases every
   linear handle, then appends EOS, footer, footer length and `ARROW1`; `AtomicFile` commits
   (atomic rename) or aborts on error. With `--threads 1` or a single chunk, `run_serial`
   converts in order on the calling thread with the same scanner and reusable builders.

Determinism: spans, batch sizes and byte layout depend only on input and options, never on
`--threads`, so output is byte-identical across thread counts (verified `-j 1/2/4/10/16`).

### 4.2 Zero-copy / allocation rules

- All per-column buffers are pre-sized from the sample: `rows_per_batch` and average field width
  give `with_capacity`; growth is amortized, never per row.
- **Utf8/LargeUtf8 columns are built as raw Arrow buffers, not via `StringBuilder`.** Per batch
  the worker owns `offs: Vec<u8>` (4- or 8-byte LE running offsets, seeded with initial 0) and
  `data: Vec<u8>`; each field appends `FieldSpan` bytes with `data.push_bytes(span)` then
  `offs.push_u32_le(data.len().to_u32())` (guarding the 2 GiB offset limit once per field). No
  `str` is created per field and no UTF-8 check runs per field.
  At batch finish: `arrow.Buffer.from_bytes(std.bytes.Bytes.from_vec(move data))` (adopts the
  `Vec` with **zero copies**; verified in `arrow/buffer.blood:46`), same for offsets, then
  `arrow.BinaryArray.from_parts(kind, move ob, move db, move nulls, 0, n)?`. `from_parts`
  validates offset monotonicity and UTF-8 **once for the whole active byte range** (SIMD
  `is_ascii` fast path; Keiser-Lemire otherwise, plus boundary checks only for non-ASCII data).
  `arrow.Buffer.from_slice` **copies** — never use it on the hot path.
- `FieldSpan` unescape (`""` → `"`) uses `csv.unescape_to_slice` into a reusable scratch buffer;
  plain spans copy straight from the input slice.
- The 64-byte structural scan runs once per input byte; field iteration is a bitmask walk over
  delimiter bits (no second byte scan).
- 64-byte alignment for IPC body buffers (`IpcWriteOptions { alignment: 64 }`) improves downstream
  mmap consumers; the writer is same-speed for uncompressed output.

### 4.3 Output path

- Open `std.sys.AtomicFile.create(out_path, 0o644)`; write the header, each batch message, EOS,
  footer in order; `commit()` (no fsync by default; `--durable` adds `commit_durable(Stable)`).
- Buffer the current IPC message in a reusable `std.bytes.Bytes` (high-water reused); flush to the
  fd with `write_all` when the message completes. Target: one syscall per batch, not per row.
- On stdout output (`-`), flush each completed batch to `std.sys.Stdio` (no mmap, no atomic rename).

## 5. Performance requirements and techniques

| # | Requirement | Implementation mandate |
|---|---|---|
| P1 | Scan/parse ≥ 1.5 GB/s/core | `csv` SIMD scanner (64 B masks) + `index_rows_prefix`; no per-field branches outside bit-walk |
| P2 | Numeric conversion ≥ 2 GB/s/core | SWAR digit loop (8 digits/iteration) for Int64/UInt64; `std.num.parse_f64_bytes` (SIMD/SWAR, Eisel-Lemire) for Float64; reject path `@cold` |
| P3 | Copy fields at memcpy speed | `Bytes.push_bytes` over `FieldSpan`; reserve offsets+data once per row group |
| P4 | Parallel throughput scales ≥ 3× on 4 cores (≥ 4 GB/s on 8) | range-parallel chunks via `std.tasks.par_for` / `par_map_dynamic`; per-worker builders; no shared mutex on hot path |
| P5 | ≤ 5 ms small-file latency | no startup heap growth; sampling capped at `--infer-rows 1024`; writer buffers preallocated `with_capacity(64 KiB)`; skip row index when `rows ≤ chunk_rows` |
| P6 | Working memory ≤ `--memory-budget` | batches flushed and dropped per chunk; `--threads` reduced until estimated wave memory fits; sample borrows mmap |
| P7 | ≤ 400 KiB binary | `blood build --release --opt 3 --lto full`; no regex/generic formatting; `@inline` hot leaves, `@cold` error paths (baseline: empty hello binary = 116 KiB in this configuration) |
| P8 | Zero per-row allocations | verified with `blood profile --alloc` and `@budget(max_heap_allocs: 0)` on the parse+append leaf |

Per-type conversion kernels (all take `[u8]` spans; return a small `Parse` enum, never `str`):

| Column type | Kernel | Notes |
|---|---|---|
| Int64 | sign + SWAR 8-digit accumulation over 8-byte loads; overflow check once per field | handles `+`/`-`, rejects empty/whitespace |
| UInt64 | same without sign; values > i64::MAX rely on u64 accumulation + overflow | type lattice promotes mixed sign to Int64/Float64/Utf8 |
| Float64 | `std.num.parse_f64_bytes` | handles `nan`/`inf`, subnormals, full Eisel-Lemire |
| Boolean | length + case-insensitive `true`/`false` check (`std.text.to_ascii_lower`/byte compare) | otherwise column widens to Utf8 during inference or errors with `-t` |
| Utf8 / LargeUtf8 | append `FieldSpan` bytes into the column data `Vec<u8>` + running offset; UTF-8 validated once per batch by `BinaryArray.from_parts` | no per-field `str`, no per-field validation |
| Null | increment row count only; `NullBuffer.new_valid(n)` | no data buffer |
| Date32 / Timestamp | fixed-width digit parse from span (no allocation); days/epoch arithmetic | ISO-8601 grammar; fractional precision checked against unit |
| Decimal128 | sign, integer digits, `.`, fraction digits; scale-check; accumulate into `i128` (`u64` hi/lo) | precision/scale validated against type parameters |
| Dictionary<Int32,Utf8> | build a `Map<Vec<u8>, i32>` per batch from spans, emit `i32` keys; the dictionary values array is emitted once before the first record batch | opt-in (M3) |

Techniques to apply explicitly:

- `@inline(always)` on the per-field parse+append leaf; `@inline(never)` on error constructors.
- `@overflow(wrap)` only on the inner offset arithmetic after bounds pre-check (documented in code).
- Avoid `str` in hot code; `str` only for schema names and diagnostics (cold).
- Batch size 65,536 rows keeps a primitive column builder at ≤ 512 KiB (fits L2), offsets ≤ 256 KiB.
- `madvise(MADV_SEQUENTIAL)` (`std.sys.advise_file`) on the input fd when ≥ 64 MiB; `MADV_WILLNEED`
  for the sample region only.
- No debug logging in release; `--stats` uses `std.perf.now_ns()` plus per-thread counters (heap
  allocs, buffer copies).
- PGO: ship a build recipe `--pgo generate` + `--pgo use` with a corpus (see §8).

## 6. Error handling

- CSV syntax errors: propagate `csv.Error` with 1-based line and offset; map to exit 3 with
  `error: <path>:<line>:<col>: <kind>` (col computed from offset − line start).
- Type errors from explicit `-t` overrides: exit 4, `row N column "name": expected TYPE, got "value"`.
- I/O errors: exit 1. Output file exists: exit 5 unless `--force`.
- Partial output is never visible: `AtomicFile` temp file is aborted on any error.
- Out of memory / budget exceeded: exit 6, tested against `--memory-budget`.

## 7. Validation & correctness strategy

1. **Round-trip oracle:** for every fixture, write Feather, read it back with `arrow.FileReader`
   (or `pyarrow` in CI), compare logical values; property tests over generated CSV (fuzzed
   delimiters/quotes/UTF-8).
2. **Interop fixture set:** committed `.csv`/`.feather` pairs produced by pyarrow for:
   empty input, header-only, ragged rows, quoted newlines, CRLF, bare CR, doubled quotes,
   embedded NUL, invalid UTF-8 (fail), huge field (cap), 0-row file, all-null column,
   int/uint edge values (i64::MIN/MAX, u64::MAX), floats (1e308, subnormals, -0.0, nan/inf),
   UTF-8 multibyte boundaries, >2 GiB offset promotion (LargeUtf8) — gated.
3. **Benchmarks:** `blood bench` harness on synthetic CSVs (10M rows × 10 cols: mixed
   int/float/str) with a fixed RNG seed; report MB/s, rows/s, p50/p99 latency for 1 KiB/1 MiB/1 GiB.
4. **Budgets:** `@budget(max_heap_allocs: 0)` tests for the scan→append leaf; `@budget(max_buffer_copies: N)` to catch accidental copies.
5. **Determinism:** hash-stability test (same input/options ⇒ identical file hash across runs and thread counts).

## 8. Milestones

| M | Deliverable | Exit criterion |
|---|---|---|
| M0 | CLI skeleton, mmap input, `csv` scan counts, streaming writer with one Utf8 column | round-trip 1 MiB fixture vs pyarrow identical |
| M1 | Type inference + all v1 types (Null/Bool/Int64/UInt64/Float64/Utf8/LargeUtf8) | fixture suite green; 1.0 GB/s single-core |
| M2 | Range-parallel workers + streaming IPC writer + memory budget + atomic output + stats | 4-core ≥ 3 GB/s; `--memory-budget 64MiB` passes on 1 GiB input; byte-identical across `--threads` |
| M3 | Timestamp/Date32/Decimal128, `-t` overrides, Dictionary opt-in | pyarrow interop for every type |
| M4 | Binary size + startup tuning, PGO recipe, benchmark report | binary ≤ 400 KiB; 1 KiB file ≤ 5 ms |
| M5 (v2) | Stdin streaming with spool fallback; >2 GiB LargeUtf8 promotion; optional LZ4/ZSTD compression | 16 GB file, memory ≤ 512 MiB, ≥ 4 GB/s |

## 9. Project layout

```
bloody_feather/
  package.blood         # deps: csv, arrow (source: .Blood)
  src/
    main.blood          # CLI parse, dispatch, exit codes
    cli.blood           # Options struct, arg parsing
    csv_scanner.blood   # row/field iteration wrapper over csv package (SIMD)
    infer.blood         # type lattice, sampling
    codecs.blood        # per-type parse + append into arrow builders
    writer.blood        # batch assembly, FileWriter orchestration, output sink
    errors.blood        # Error enum, diagnostics mapping
  *_tests.blood         # mirrors src/ file-for-file
  benches/
    bench_convert.blood # blood bench public bench_* fns
  fixtures/             # generated + pyarrow goldens (small, committed)
  tools/
    gen_fixtures.py     # dev-only: pyarrow cross-check generator (not shipped)
```

Manifest:

```blood
Package {
    name: "bloody_feather"
    version: "0.1.0"
    entry: "bloody_feather.main"
    deps: [
        Dep { name: "csv", source: .Blood }
        Dep { name: "arrow", source: .Blood }
    ]
}
```

## 10. Blood-specific implementation notes

- `csv` package is pure and zero-capability; `arrow` is pure. Capabilities required by the app:
  `Fs`, `Env` (args via `std.os.args()` needs `Env`), `Stdio` for `-` output, `Scheduler` for
  `PoolTasks` (verified: `provide { std.tasks.PoolTasks }` without `.Scheduler` in `caps` is
  rejected with `service_wiring`); declare `caps: [.Fs, .Env, .Stdio, .Scheduler]` in
  package.blood. No `ffi` block is required anywhere in the app.
- Verified wiring pattern (compiler-checked):
  - `main` declares `needs { std.sys.Fs, std.sys.Stdio, std.sys.Env }` — each has a default
    host layer, so `main` needs no `provide { std.sys.Host }` block. (`std.sys.Host` is a
    composite layer usable in `provide` when a helper needs the whole bundle.)
  - `main` must **not** list `std.tasks.Tasks` in `needs`: it has no default layer and a program
    root is refused with `service_wiring` ("the program root needs `std.tasks.Tasks`, which has
    no `default` layer"). Instead, helpers declare `needs { std.tasks.Tasks }`, and `main` (or
    the helper's caller) wraps the call in `provide { std.tasks.PoolTasks } { ... }`.
  - For `mmap`: `std.sys.Fs.mmap_ro_os(OsPath)` returns a linear `std.ReadMap` (bind path via
    `std.path.OsPath.from_str`, close with `defer`).
- `std.os.args()` returns `Vec<str>`; arg parsing is hand-rolled (no `cli.Command` derive in v1 to
  keep binary small; revisit if CLI grows).
- Exit codes: `pub fn main() -> u8` returns the code; failures printed via
  `std.sys.Stdio.write_err_bytes`.
- Streaming writer: `arrow.write_record_batch_message` takes `(mut out, batch, options,
  mut scratch)` and returns `(meta_len, body_len)`; record each `FileBlock` as
  `{ offset = out.len() before message, meta_len, body_len }`. `arrow.FbBuilder` +
  `arrow.encode_schema_fb` build the footer; `MetadataVersion.V5 = 4` (Arrow spec constant).
  `arrow.FileWriter` (in-memory) is the byte-layout reference and test oracle.
- `RecordBatch.new(schema.clone(), columns)` requires all columns to match the schema; build the
  schema once and clone per batch.
- Column construction per batch (verified API):
  - Fixed-width: `arrow.PrimitiveBuilder<T>.with_capacity(n)` + `.append(v)` / `.append_null()`
    (lazy validity bitmap; direct LE store), `.finish_as(move b, DataType.Int64)`.
  - Boolean: `arrow.BooleanBuilder.with_capacity(n)` + `.append(bool)` / `.append_null()`.
  - Utf8/LargeUtf8: raw `offs`/`data` `Vec<u8>` buffers → `arrow.Buffer.from_bytes(
    std.bytes.Bytes.from_vec(move vec))` → `arrow.BinaryArray.from_parts(...)` (§4.2). This is
    the zero-copy path; `arrow.StringBuilder` is the convenience fallback (takes `str` per field).
  - Null: `arrow.Array.Null(arrow.NullArray.new(n))`.
  - Validity for raw-built columns: `arrow.NullBuilder` (`append_valid`/`append_null`/`append_n_valid`,
    `.finish()`) exists publicly for building the `NullBuffer` without per-field allocation in
    the all-valid case (zero bitmap).
- Inference sample uses `csv.Cursor.next_row(data, opts, mut spans)` (borrowed spans, zero copy).
- Avoid `str` concatenation in hot code; error strings only.
- `std.sys.advise_file(fd.borrow(), 0, len, .Sequential)` needs a `BorrowedFd`; for mmap use
  `ReadMap.advise(.Sequential)` instead. 

## 11. Risks and open questions

- **Per-batch UTF-8 validation cost:** `BinaryArray.from_parts` validates UTF-8 over the whole
  active data range per batch (SIMD ASCII skip fast path; Keiser-Lemire for non-ASCII + boundary
  check per offset). On mostly-ASCII data this is cheap; on dense UTF-8 it adds a second pass over
  the copied bytes. Mitigation: measure; if >10% of time, validate once on the input data slice
  per batch before building (`std.bytes.validate_utf8`) and cache the verdict, or accept
  double validation for safety in v1.
- **Type sample accuracy:** a 1024-row sample may mis-type a column (later rows non-numeric).
  With inferred types, a later-row mismatch widens the batch to an error: exit 4 with the row and
  column and advice to pass `-t COL=Utf8` or `--infer-rows 0` (all Utf8). v1 does not silently
  re-type. Optional v2: auto-fallback by buffering the first non-conforming batch and rewriting it
  as Utf8.
- **LargeUtf8 >2 GiB:** v1 restricts Utf8 data to 2 GiB per file with a clear error; v2 switches to
  `LargeStringBuilder` after a pre-pass.
- **Parallel chunk memory:** wave size = min(`--threads`, floor(budget / estimated_chunk_bytes));
  with 8 workers × 256K-row chunks the buffer footprint can exceed the budget — the scheduler must
  lower `batches_per_chunk` or serialize waves. Tested with `--memory-budget 64MiB`.
- **Dictionary encoding:** deferred to M3; Utf8 offsets are already compact for 1B–10B strings.
- **arrow FileWriter footer constants are private** (`FB_METADATA_V5`, `ARROW_FILE_MAGIC`); the app
  defines them locally with comments referencing the Arrow IPC spec (magic `ARROW1`, metadata
  version 4 = V5). Byte-identity test against `arrow.FileWriter` guards drift.

## 12. Definition of done (v1)

- All fixtures in §7 pass against pyarrow-produced Feather files (values and schema).
- Throughput ≥ 1.5 GB/s/core and ≥ 3 GB/s on 4 cores on the reference machine (Apple M-series
  arm64; Linux x86-64 CI).
- 1 KiB file end-to-end ≤ 5 ms; release binary ≤ 400 KiB; memory ≤ budget.
- `blood check`, `blood lint`, `blood test` clean; `blood profile --alloc` shows zero per-row
  allocations in the hot path; `@budget` tests enforce it.
- `SPEC.md` updated with measured numbers and any deviations.

---

## 13. Implementation status

### M0 — done (v0.1.0)

Delivered: CLI (`--help`, `--version`, option parsing with exit codes 0/1/2/3/4/5), mmap input,
`csv.Cursor` streaming scan, header/`-H`/`--names` handling with deterministic name dedupe
(`column_N`, `_2`, …), unquoted-empty = null vs `""` = empty string, multi-batch streaming IPC
file writer with per-message flush to `AtomicFile` (atomic rename, `--durable` = Stable fsync),
`--stats` JSON and summary line. All columns are Arrow `Utf8` in M0; type inference/typed codecs
are M1.

Verified:
- 27 unit/round-trip tests (`blood test`), `blood check` and `blood lint` clean.
- Streaming writer byte-identical to `arrow.FileWriter`; 1 MiB fixture logical values identical to
  expected parse via `pyarrow 14.0.2`; 13 edge-case fixtures read by pyarrow (empty, header-only,
  CRLF, quoted newlines, escaped quotes, blank lines, short/long rows, unicode, empty/quoted-empty
  fields, 100 KB field, NUL byte).
- Performance (Apple arm64, warm cache): 80.6 MB / 1M rows × 10 cols → 135–170 ms
  (~0.5 GB/s end-to-end, including Arrow encoding), 1 MiB file 11.8 ms, release binary 450 KiB.

Deviations from the draft: `--tsv`, `-H`, `--names`, `--strict`, `--keep-bom`, `--row-group-size`,
`--force`, `--quiet`, `--stats`, `--durable` are implemented; flags for inference (`-t`, `--schema`,
`--null-marker`, `--infer-rows`, `--no-validate-utf8`, `--trace-arrow`), `--threads`,
`--memory-budget`, and stdin/stdout `-` are deferred to their milestones. `--names` dedupe reserves
all later raw names up front so `a,a,a_2` becomes `a, a_3, a_2`.

### M1 — done (v0.2.0)

Delivered: sampled type inference over the first `--infer-rows` data records (default 1024;
`0` disables and makes every column `Utf8`) with the `Obs` lattice (`Null < Boolean < Int64 <
{UInt64 | Float64} < Utf8`, Boolean never mixing with numerics); typed column codecs built
directly into Arrow buffers (no per-row allocation): `Null` (`NullArray`), `Boolean`
(`BitmapBuilder` + lazy `NullBuilder`), `Int64`/`UInt64`/`Float64` (`PrimitiveArray.from_parts`
over little-endian bytes, `f64` via `std.f64.to_bits`), `Utf8` (`i32` offsets) and `LargeUtf8`
(`i64` offsets) via `BinaryArray.from_parts`; per-column null validity everywhere. CLI flags:
`--infer-rows N`, `-t/--type COL=TYPE` (repeatable; column name or 1-based number; aliases
`i64/u64/f64/bool/string`), `--schema FILE` (`name:TYPE` per line, `#` comments), `--null-marker
STR` (repeatable). Null semantics: unquoted empty always null, `--null-marker` text null,
quoted empty string `""` remains an empty **string** (text observation). Conversion of a
value that does not fit the resolved type (or a later non-conforming value in a sampled
column) is exit 4 naming the data row and column. Unknown/planned (`Timestamp`, `Date32`,
`Decimal128`, `Dictionary`) types in `-t` are usage errors (exit 2); in `--schema` they are
schema errors (exit 4).

Verified:
- 52 tests (`blood test`); `blood check` and `blood lint` clean (0 findings).
- pyarrow 14.0.2 interop: all 7 types, i64/u64 limits, int/uint widening rules, float
  edge values (1e308, 5e-324, -0.0, nan, ±inf), booleans with nulls, null markers, `-t`
  overrides (name and index), `--schema` file, `--infer-rows 0`, quoted numerics, LargeUtf8,
  headerless inference, multi-batch typed files; exit codes 0/1/2/3/4/5 through the binary.
- Performance (Apple arm64, warm cache): 80.6 MB / 1M rows × 10 cols mixed
  (int/float/bool/string) → 160–180 ms (~0.45–0.5 GB/s end-to-end), output 97 MB
  (down from 111 MB all-Utf8); release binary 533 KiB.

Deferred to M2+: `--threads`, `--memory-budget`, `--no-validate-utf8`, `--trace-arrow`,
stdin/stdout `-`, Date32/Timestamp/Decimal128/Dictionary types.

### M2 — done (v0.3.0)

Delivered: range-parallel chunked conversion. After naming/type resolution, one SIMD pass
(`csv.index_rows_prefix`, stride = `--row-group-size`) cuts the data region into record-boundary
chunks; each chunk is converted independently by `process_chunk` (csv Cursor + typed `ColBuild`s
+ `arrow.write_record_batch_message`) into one pre-serialized IPC RecordBatch message. Chunks run
through `std.tasks.for_n_bounded` inside `provide { std.tasks.PoolTasks }`; waves are sized by
the memory budget (`budget_chunks`: 1 MiB + 4× chunk bytes per in-flight chunk) and results are
written in input order through the streaming `IpcStream.add_chunk` (file-block table, EOS,
footer, atomic commit). `--threads N` (`-j`, 0 = auto online CPUs capped at 32, 1 = serial,
max 64) and `--memory-budget BYTES` (K/M/G suffixes, minimum 8M, default 512M); `--stats` JSON
gained `chunks` and `threads`. Errors from workers are translated to global coordinates
(chunk-local csv line/offset → physical line and byte offset; cell errors add preceding-chunk
rows) in input order, so the first error reported is the first error in the file regardless of
worker scheduling. Blank-line/ragged/type/CSV error coordinates verified through the binary.

Verified:
- 72 tests (`blood test`); `blood check` and `blood lint` clean (0 findings).
- Determinism: byte-identical output (same SHA-256) across `-j 1/2/4/8/10` on 80.6 MB input,
  and across thread counts / tiny memory budget in unit tests.
- pyarrow 14.0.2: parallel multi-chunk typed file (1000 rows, rg=37, -j 8), quoted
  newlines/CRLF across chunk boundaries (rg=1, -j 8), null markers, strict blank/ragged/CSV
  errors (exit 3 with global line), type errors (exit 4 with global row).
- Performance (Apple arm64, 10 logical CPUs, warm cache, 80.6 MB / 1M rows × 10 mixed cols):
  `-j 1` 165 ms (488 MB/s), `-j 2` 131 ms, `-j 4` 96 ms, `-j 10` 78 ms median / 53 ms min
  (~1.03–1.5 GB/s). Chunk conversion alone scales 163 ms serial → 44 ms at 8 workers; the
  remaining wall time is the serial 96 MB write (~25 ms) plus the 13 ms index pass.
  Release binary 700 KiB.

Deferred to M3+: Date32/Timestamp/Decimal128/Dictionary types, `--no-validate-utf8`,
`--trace-arrow`, stdin/stdout `-`, optional LZ4/ZSTD compression.

### M3 — done (v0.4.0)

Delivered: `Date32`, `Timestamp(unit[, timezone])`, `Decimal128(precision, scale)` and
`Dictionary<Int32, Utf8>` as explicit column types via `-t COL=TYPE` and `--schema`:

- **Value parsers** (`src/values.blood`): ISO-8601 `YYYY-MM-DD` → `Date32` (days since epoch via
  civil-date arithmetic, leap-year/month-day validation); `YYYY-MM-DD[T ]HH:MM:SS[.fraction][Z|±HH:MM]`
  → `Timestamp` in `s|ms|us|ns` (fractional precision checked against unit; naive = UTC; offsets
  applied); decimal strings → 128-bit two's-complement LE integer scaled by `10^scale` with
  `|value| < 10^precision` (pure `u64` hi/lo arithmetic, no native i128).
- **Dictionary** (`src/dict.blood`): per dictionary column, one pass collects distinct non-null
  values, sorts them lexicographically (`DictTable`), and builds the Int32 key column from binary
  search. `IpcStream.add_dictionary` emits a `DictionaryBatch` message before all record batches
  and records its block in the file footer; schema fields carry `dict_id = column index`.
- **Types/grammar** (`src/types.blood`): `ColType` gained `Date32`, `Timestamp { unit, tz }`,
  `Decimal128 { precision, scale }`, `Dictionary`; `parse_type_name` parses the full grammar
  (`Timestamp(ms,UTC)`, `Decimal128(18,2)`, `Dictionary<Int32, Utf8>`, aliases `date`, `i32`,
  `string`), rejecting bad units, precision/scale ranges, malformed brackets.
- **Builders** (`src/column.blood`): Date32 as i32, Timestamp as i64 (unit scaled), Decimal128
  as 16-byte LE, Dictionary as Int32 keys + shared Utf8 values; new `CellErrKind` values
  (`BadDate32`, `BadTimestamp`, `BadDecimal128`, `DictKeyMissing`) with row/column messages.

Verified:
- 79 tests; `blood check` and `blood lint` clean (0 findings).
- pyarrow 14.0.2 interop: all four types via `-t` and `--schema` files (date32[day],
  timestamp[ms, tz=UTC], decimal128(10, 2), dictionary<values=string, indices=int32>), values
  including nulls, invalid dates (`2024-02-30`), fractional overflow, precision overflow, and
  out-of-range decimals; parallel multi-batch dictionary columns (rg=1, `-j 8`); header-only
  files with M3 types; exit 4 with row/column messages for bad values.
- Sanity benchmark (200k rows, 3 cols, one dictionary column): 19.8 ms serial → 8.2 ms at `-j 8`.
- Release binary 832 KiB (M3 adds value parsers + dictionary path; binary-size work remains
  deferred per the M2 analysis).

Note: `Timestamp` timezone is carried as field metadata only (values are UTC epoch units);
`Decimal128` supports `0 <= scale <= precision <= 38`; Dictionary requires
`Dictionary<Int32, Utf8>` exactly and is not inferred (explicit only).

### M4 — done (v0.5.0)

Goal: binary weight + startup/latency tuning, PGO recipe, benchmark report.

Changes:
- **Dedicated worker threads replace `PoolTasks`** (`src/convert.blood`): each worker thread
  maps the input file itself (`std.sys.Fs.mmap_ro_os` — no 80 MB copy) and converts a
  contiguous slice of chunks. `--threads` maps to thread count; `--threads 0` uses
  `std.os.cpu_count()` (needs `ffi: Ffi {}` in the manifest; `std.sys.Threads` auto-wires
  `Threads.Live` in `main`; tests provide `Threads.Live` + `os.Libc`). Worker stacks are 1 MiB.
- **Own uncompressed IPC message writer** (`src/ipcmsg.blood`): builds record-batch and
  dictionary-batch messages directly from our raw column buffers (field nodes, buffer
  descriptors, aligned body in one buffer). This drops `arrow`'s compression-aware writer and
  its zstd codec from the link (~53 KB) and avoids cloning arrow arrays. Byte-identical to
  `arrow.StreamWriter` (unit test); `ColBuild.to_raw` validates UTF-8 once per batch.
- **No `Map`/`Set` in the pipeline**: dictionary table built by sort+dedupe, schema/name dedupe
  by linear scan (column counts are small), removing hash-set/map code.
- **Allocation fixes** from the M2 analysis: per-column initial string capacity estimated from
  chunk size / column count (was chunk size × every string column → 436 MB allocation traffic),
  single-buffer message assembly (no body copy), `@inline` on push leaves, `@cold` on error
  formatters.
- **PGO recipe** `tools/pgo.sh` (`OPT=3` speed or `OPT=z` size): instrumented build →
  training runs (j=4 and j=1) → `llvm-profdata merge` → `--pgo use` build.

Measured (Apple arm64, 10 logical CPUs, 80.6 MB / 1M rows × 10 mixed cols, warm cache):

| Build | Size | j=1 | j=10 |
|---|---|---|---|
| `-O3 --lto full` | 521 KiB | 133 ms (606 MB/s) | 52 ms (1.54 GB/s) |
| `-O3 --lto full --pgo use` | 489 KiB | 126 ms (638 MB/s) | 54 ms |
| `-Os --lto full` | 408 KiB | 159 ms (508 MB/s) | 57 ms (1.41 GB/s) |
| **`-Oz --lto full`** | **361 KiB** | 237 ms (340 MB/s) | 71 ms (1.14 GB/s) |
| `-Oz --lto full --pgo use` | 361 KiB | 202 ms (399 MB/s) | 67 ms (1.20 GB/s) |

- **Binary target met at `-Oz`: 361 KiB ≤ 400 KiB** (was 700 KiB before M4). `-O3` is 521 KiB.
- Startup: `--version` 3.4 ms (empty Blood binary 3.5 ms, `/usr/bin/true` 2.6 ms); 1 KiB
  conversion 3.9 ms end-to-end → the ≤ 5 ms latency target holds.
- RSS: 122 MB serial / 287 MB parallel for the 80.6 MB file (input mmap 80 MB + in-flight
  messages in a wave); 1.9 MB for a 0.5 KB file.
- Output verified with pyarrow 14.0.2 (all M3 types + 1M-row parallel file) after the raw
  message writer switch.
- 79 tests, `blood check` clean, `blood lint` 0 findings.

Still open relative to the original targets: single-core ≥ 1.5 GB/s and 8-core ≥ 4 GB/s
(needs the column-major hot loop + streaming writer from the M2 analysis); parallel RSS ≈ 3.6×
input (needs an ordered streaming writer instead of wave-join). Binary ≤ 400 KiB requires the
`-Oz` build; `-O3` remains 521 KiB for speed.

### M5 — done (v0.6.0)

Goal: streaming I/O, optional body compression, and final performance/efficiency work validated on
real MOEX FORTS orderlog data.

Changes:
- **stdin `-` / stdout `-`**: `INPUT -` spools stdin to a scratch `TempFile` (1 MiB `read_in`
  chunks) then runs the normal mmap pipeline, removing the spool afterwards; `OUTPUT -` writes
  the Feather file to stdout (`OutSink` enum: `File(AtomicFile)` with atomic commit or
  `Stdout`). Byte-identical to the file path (verified: same SHA-256).
- **`--compress zstd|lz4`**: optional Arrow IPC body compression (`BodyCompression` BUFFER
  method, per-buffer 8-byte uncompressed-length header, incompressible buffers stored raw with
  all-ones length), emitted by our own message writer via `std.compress.zstd` / the `lz4`
  package. zstd on the 447 MB orderlog: 440 MB → **56 MB (7.8×)**, same values as source
  Parquet; lz4: 104 MB. `Codec.None/Lz4/Zstd`.
- **Real-data hot path**: dictionary building replaced `Map<Vec<u8>,u32>` + per-row copy + sort
  of all rows with an allocation-free open-addressing `DictSet` (FNV-1a, stored byte spans,
  grow at 70%) and one `csv.scan_rows` pass over all dictionary columns; chunk conversion
  rewritten as a `csv.RowSink` (batched SIMD spans, no per-row `Vec<FieldSpan>` pushes, direct
  `data[start..end]` instead of clamped `FieldSpan.slice`); per-column string capacity estimated
  from chunk size ÷ columns; single-buffer IPC message assembly; `madvise(SEQUENTIAL)` on
  large mmaps; `--strip-blame` build flag (−50 KB).
- **Real-data suite** `tools/moex_suite.py`: per day — convert CSV → Feather, compare every
  column against the source Parquet (pyarrow), byte-identical across `-j 1`/`-j 10`, zstd
  values equal to source, stdin/stdout round-trip identical.

Measured on real MOEX orderlog (CRU6 July 2026, 10 cols, SYMBOL/TYPE as Dictionary<Int32,Utf8>):

| Day | Rows | CSV size | Time (-j 10) | Throughput | Oracle | zstd |
|---|---|---|---|---|---|---|
| 20260701 | 5,770,834 | 409 MB | 1.51 s | 271 MB/s | EXACT | 52 MB (7.7×) |
| 20260702 | 4,374,642 | 307 MB | 1.06 s | 289 MB/s | EXACT | 39 MB (7.8×) |
| 20260706 | 6,356,924 | 447 MB | 1.50 s | 297 MB/s | EXACT | 56 MB (7.8×) |
| 20260707 | 5,825,040 | 409 MB | 1.46 s | 279 MB/s | EXACT | 52 MB (7.8×) |

- Every column of every day identical to the source Parquet (44.6M rows combined in the 3.1 GB
  stress file, ~310 MB/s, 682 batches).
- Synthetic 80.6 MB file: `-O3 --strip-blame` 600 KB, 133 ms serial (608 MB/s) / 54 ms at
  `-j 10` (1.5 GB/s); `-Oz --strip-blame` **377 KiB** (≤ 400 KiB target met, with both codecs),
  196 ms serial / 98 ms `-j 10`. Startup 3.4 ms; 1 KiB file 3.9 ms (≤ 5 ms target met).
- 80 tests, `blood check` clean, `blood lint` 0 findings.

Known gaps left open (honest status vs the original M5 exit criteria):
- **16 GB file, memory ≤ 512 MiB**: not met. Input is `mmap`ed whole and every page is touched,
  so RSS follows the file size (3.1 GB file → 3.47 GB RSS; 447 MB → 0.73 GB). Hitting 512 MiB
  needs a windowed read/pread path instead of whole-file mmap and an ordered streaming writer
  that does not hold a whole wave of serialized chunks.
- **≥ 4 GB/s**: not met. Best measured is 1.5 GB/s (synthetic) / 0.66 GB/s (orderlog) at
  `-j 10`; remains compute-bound on the per-cell parse/append loop (profile: csv scan ~27%,
  RowSink ~43%, dict lookup ~6%, write ~10%).
- >2 GiB **per-column Utf8** data still fails with a clear exit-4 message (offset limit is
  per batch of 65,536 rows, so multi-GB *files* work; a single column >2 GiB of text does not).

### M6 — done (v0.7.0): true pipeline (incremental scanner, persistent pool, in-order writer)

Replaces the wave-join parallel design (M2) with a continuous producer/pool/writer pipeline:

- **`SpanScanner`** (`src/chunk.blood`): incremental chunk boundary scanner. Calls
  `csv.index_rows_prefix` on bounded windows (initial 256 KiB, adapts to ~2 chunks of observed
  row width, max 8 MiB; widens for a record larger than the window) and yields `ChunkSpan`s on
  demand. No whole-file indexing prepass; the first chunk can be dispatched immediately. Spans
  are byte-identical to a single full-file pass; syntax errors are reported at global line/byte
  only after all earlier dispatched chunks have drained, preserving first-error-in-file-order.
- **Persistent worker pool** (`src/pool.blood`): `min(threads, 32, est. chunks)` OS threads
  spawned once. Each worker opens the input read-only and reads its chunk with `pread` into one
  reusable buffer (no per-worker `mmap`, so resident memory no longer multiplies per thread).
  Builders are created once and reused across chunks: the sink owns a `Vec<ColBuild>`, and
  `ColBuild.take_raw()` moves each buffer into the IPC message and `ColBuild.adopt_raw()` returns
  the same allocation (cleared, capacity kept) for the next chunk. `BitBuf`/`NullBits` replace
  `arrow.BitmapBuilder`/`NullBuilder` inside `ColBuild` so validity and boolean bitmaps can be
  moved out and adopted back without copying.
- **Lock-free reorder ring**: workers claim chunk indices with an atomic `fetch_add`, wait on a
  Release/Acquire `published` counter, and publish `ChunkOutcome` (non-Copy `ChunkPayload` or
  `ChunkFail`) through a `std.hot` shared box per ring slot (`cap = min(2×threads, 64)`), with an
  atomic per-slot state (0 empty, 1 ready, 2 error). The writer consumes slots strictly in index
  order and writes each message straight to the atomic output file. Dispatch stops when `cap`
  chunks are in flight or the next chunk's estimated working set (`4× chunk bytes + 1 MiB`)
  would exceed `--memory-budget`; a deferred span is held in a pending slot, never dropped.
  No channels or mutexes (their blocking runtime cost ~100 KB in `-Oz`); workers spin briefly
  then sleep via `std.sys.SleepSys.usleep`.
- **Serial path** (`run_serial`): same `SpanScanner` and a reused builder set, in order on the
  calling thread; used for `--threads 1` or single-chunk inputs.
- `src/convert.blood`: `pipeline_body` resolves one seed span, writes dictionary batches if
  any, then calls `run_pool` or `run_serial`; `plan_chunks`/`max_chunk_bytes`/`budget_chunks`
  removed.

Measured on macOS arm64 (10 logical CPUs, warm cache) with the `-O3 --lto full --strip-blame`
build, old (wave-join) → new (true pipeline), interleaved medians:

| Workload | Threads | Old | New | Speedup |
|---|---|---|---|---|
| Synthetic 80.6 MB | 1 | 125.9 ms (640 MB/s) | 118.1 ms (683 MB/s) | 1.07× |
| Synthetic 80.6 MB | 4 | 64.4 ms | 38.6 ms (2.09 GB/s) | 1.67× |
| Synthetic 80.6 MB | 8 | 50.5 ms | 35.4 ms (2.28 GB/s) | 1.43× |
| Synthetic 80.6 MB | 10 | 52.1 ms | 38.9 ms (2.07 GB/s) | 1.34× |
| Orderlog 447 MB | 1 | 1186.7 ms (376 MB/s) | 1169.9 ms (382 MB/s) | 1.01× |
| Orderlog 447 MB | 4 | 711.3 ms | 585.7 ms (762 MB/s) | 1.21× |
| Orderlog 447 MB | 8 | 631.4 ms | 535.9 ms (833 MB/s) | 1.18× |
| Orderlog 447 MB | 10 | 630.5 ms | 520.7 ms (858 MB/s) | 1.21× |

Linux x86-64 (FORGE-D8, Ryzen 9 7950X, 32 threads), interleaved medians:

| Workload | Threads | Old (`-Oz` release asset) | New (`-O3`) | Speedup |
|---|---|---|---|---|
| Synthetic 80.6 MB | 1 | 169.0 ms (477 MB/s) | 139.7 ms (577 MB/s) | 1.21× |
| Synthetic 80.6 MB | 4 | 119.7 ms | 85.9 ms (938 MB/s) | 1.39× |
| Synthetic 80.6 MB | 16 | 104.7 ms | 100.0 ms (806 MB/s) | 1.05× |
| Orderlog 447 MB | 1 | 1713 ms (261 MB/s) | 1455 ms (307 MB/s) | 1.18× |
| Orderlog 447 MB | 8 | 1080 ms | 845 ms (529 MB/s) | 1.28× |
| Orderlog 447 MB | 16 | 1034 ms | 860 ms (519 MB/s) | 1.20× |

Final release binary sizes (`--opt z --lto full --strip-blame`): macOS 402,758 B (393 KiB),
Linux 409,496 B (400 KiB, ≤ 400 KiB target). `-O3 --lto full --strip-blame`: 616,213 B macOS /
654,176 B Linux.

Peak RSS on the 447 MB orderlog with the new pipeline (workers read via `pread`, only the main
thread maps the whole file): 437 MiB `-j 1`, 467 MiB `-j 2`, 615 MiB `-j 10` (was 702–715 MiB
at `-j 10` with per-worker `mmap`).

Verification: 83 tests (`blood test`, also `--release`) pass on macOS and Linux; `blood check`
clean; `blood lint` 0 findings; 34/34 pyarrow 27 checks on Linux for both `-Oz` and `-O3`
binaries; MOEX orderlog CRU6 2026-07-06 all 10 columns exact against the source Parquet at
`-j 1/10/16`; output byte-identical to the old pipeline across `--row-group-size` 1, 2, 7,
100, 65536 and `-j 1..16`; mid-stream type error reports the exact global row at every thread
count; `--memory-budget 8M` output identical to the default budget; zstd/lz4, stdin/stdout,
header-only, empty, and single-record-wider-than-window inputs verified.
