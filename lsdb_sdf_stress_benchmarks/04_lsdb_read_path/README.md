# 04: LSDB read path compared with pyarrow

**What it does.** `readbench.py` reads the same four columns from the same N partitions of one HATS catalog with five
readers, and reduces each to one mean value. The readers are:

- pyarrow, to an Arrow table;
- pyarrow, to pandas with numpy types;
- pyarrow, to pandas with Arrow types;
- nested-pandas;
- the full lsdb path: `open_catalog`, `map_partitions`, `compute`.

For each reader it records wall time, bytes read and the number of read system calls (from `/proc/self/io`). The
readers run as threads inside one process, not as Dask worker processes, so the I/O counters include all the reads.

**Data.** By default Gaia DR3 (`/sdf/data/rubin/cosmicdata/lsdb/gaia_dr3/gaia`: 2016 partitions, 713 GB, 153
columns). Any HATS catalog works with `--root` and a numeric `--column`.

**Smoke test.** `./run_smoke.sh`: 16 partitions, 4 threads, 2 repeats, about 1 minute. It passes if every reader
returns the same mean.

**Full run.**

```bash
python readbench.py --n-partitions 0 --threads 8 --reps 3
```

This uses a warm cache. One pass over the 4 columns of all 2016 partitions reads ~56 GB, so 3 repeats x 5 readers
read ~840 GB in total.

For a cold cache, use `--no-warm --reps 1 --offset <N>`, where the offset skips partitions that were already read.
`posix_fadvise` cannot clear the Weka cache on `/sdf/data`, so only partitions no process on the node has read are
cold.

**Recorded results** (sdfiana033 unless noted).

- Same 4 columns, 192 partitions: lsdb 4.0 s, pyarrow 2.7 s, bytes read within 1% (2026-09).
- Same 4 columns, 48 partitions: lsdb 2.0 s, pyarrow 1.1 s (2026-10-13).
- Full Gaia, 1 requested column: lsdb 320 s and 56 GB read, pyarrow 88 s and 10 GB read (2026-09). This gap is
  not a fair comparison. lsdb always also reads `ra`, `dec` and `_healpix_29`, so it read 4 columns and pyarrow
  read 1.

**Over S3.** `readbench_s3.ipynb` runs the same columns, partitions and readers against the SLAC Weka S3 gateway
(`https://sdfdatas3.slac.stanford.edu`, bucket `rubin-benchmarks`, key `lsdb/gaia_dr3/gaia`). The bucket serves
`/sdf/data/rubin/shared/benchmarks`, a separate copy of the same Gaia catalog. It adds a reader using pyarrow's own
S3 client (`pa_arrow_native`) and a ranged-GET test with no Parquet decoding. It needs a read-only key for the bucket.

**POSIX vs S3, 192 partitions, same 4 columns (~5.9 GB).** Three ways in:

| access path | where the client ran | reader | wall time | Gbps |
|---|---|---|---|---|
| POSIX, `/sdf/data` | S3DF, sdfiana033, warm cache | lsdb | 4.0 s | 11.8 |
| POSIX, `/sdf/data` | S3DF, sdfiana033, warm cache | pyarrow | 2.7 s | 17.5 |
| S3 gateway, over the WAN | NERSC Perlmutter GPU node | lsdb | 16.7 s | 2.8 |
| S3 gateway, over the WAN | NERSC Perlmutter GPU node | nested-pandas | 15.8 s | 3.0 |
| S3 gateway, over the WAN | NERSC Perlmutter GPU node | pyarrow, native S3 client | 8.9 s | 5.3 |
| S3 gateway, whole objects, no decode | NERSC Perlmutter GPU node | warp, 64 streams | | 49.4 |

POSIX rows are the recorded results above, with Gbps worked out from the same byte count. S3 rows: 8 threads,
2 repeats, 2026-11-06. The warp row is raw GETs of whole Gaia partition files, so it shows what the gateway and the
network path can deliver to one node.

![POSIX vs S3, 192 partitions](results/posix_vs_s3_192.png)

- The gateway and the network are not the limit. The readers are: from the same node, whole-object GETs run ~9x
  faster than the best column reader.
- lsdb and nested-pandas read through s3fs. pyarrow's own S3 client is about 2x faster on the same bytes.
- Threads past 4 do not help any reader (64 partitions, 1 to 32 threads, below). In these runs the threads sit
  outside lsdb, one partition per thread, rather than in lsdb's own Dask client.
- Plain `pq.read_table` through s3fs with default settings reads ~31x the needed bytes and runs at ~0.11 Gbps.
- The same test run at different times moved by up to about a third. Load on the file system behind the gateway
  matters.
- The POSIX and S3 runs differ in node, network path and cache, so the gap between them is an upper bound on what S3
  itself costs.

![S3 throughput vs client threads, 64 partitions](results/s3_threads_64.png)

Every S3 run (reader, partitions, threads, Gbps, wall time, wire bytes over needed bytes) is in
`results/s3_perlmutter_2026-11.csv`.

**Origin.** `analysis/lsdb/perf/issue-1010-io/readbench.py`, written to check lsdb#1010. The catalog, column,
partition selection, thread count and readers were turned into arguments.
