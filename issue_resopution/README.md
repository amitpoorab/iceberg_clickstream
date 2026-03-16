# Issue Resolution: Memory Failures During Clickstream Generation

## Summary
The generator failed due to memory pressure in two places:
1. **Python driver memory** (Error 137 / OOM) while building large in‑memory lists of events before creating a Spark DataFrame.
2. **Spark JVM heap** (Java heap space) during Parquet/Iceberg writes inside the Docker container.

These issues also caused **missing data files** in the Iceberg warehouse, which corrupted the table metadata and triggered `FileNotFoundException` during reads.

## Root Causes
- **Python OOM**: `generate_batch()` returns a large list of events and we build a second list of dicts (`events_data`) before `createDataFrame()`. With large `BATCH_SIZE`, RAM usage spikes and the process is killed (Error 137).
- **Spark OOM**: Local Spark inside Docker uses a single JVM for driver+executor. With limited Docker memory (7.47 GB), large partitions and Parquet writers exceed heap.
- **Iceberg corruption**: Failed runs left metadata pointing to data files that were never fully written, causing `FileNotFoundException` on queries.

## Improvements Implemented
### 1) Configurable batch size and total events
Added environment variables to control generation size without editing code:
- `NUM_EVENTS`
- `BATCH_SIZE`

### 2) Safe Spark memory and write tuning
Added optional Spark tuning via environment variables:
- `SPARK_DRIVER_MEMORY`
- `SPARK_EXECUTOR_MEMORY`
- `SPARK_SHUFFLE_PARTITIONS`
- `SPARK_MAX_RECORDS_PER_FILE`
- `WRITE_PARTITIONS` (repartition before write)

These allow smaller partitions and lower memory per task.

### 3) Better diagnostics
Added structured logging and fail‑fast error handling to pinpoint failures:
- Batch timing and throughput logs
- Explicit error logging for table creation / append
- Safer parsing for env values

### 4) Avoiding table‑exists failures
Switched to detecting existing tables and appending if they already exist, instead of failing on `create()`.

### 5) Clean recovery from corrupted tables
When missing‑file errors appeared, the Iceberg warehouse was wiped with:
- `make clean`
- `make start`
Then generation was re‑run from scratch.

## Final Working Configuration (Docker limit: 7.47 GB)
Used smaller batches and lighter JVM memory:

```
NUM_EVENTS=100000000 \
BATCH_SIZE=200000 \
WRITE_PARTITIONS=80 \
SPARK_DRIVER_MEMORY=3g \
SPARK_EXECUTOR_MEMORY=3g \
SPARK_SHUFFLE_PARTITIONS=80 \
SPARK_MAX_RECORDS_PER_FILE=100000 \
make generate
```

## Result
- Completed all 100,000,000 events successfully.
- No Python OOM or Spark heap OOM.
- Iceberg tables were consistent and queries succeeded.

## Notes
- If Docker memory is increased, you can raise `BATCH_SIZE` and Spark memory cautiously.
- If you see `FileNotFoundException`, run `make clean` + `make start` and regenerate.
