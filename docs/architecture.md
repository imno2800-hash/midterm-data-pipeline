# Data Pipeline Architecture

## 1. Overview

The project implements a hybrid data pipeline with two complementary processing paths:

1. Full / Initial Pipeline
2. Path B Incremental Pipeline

The architecture separates ingestion, quality processing, validated storage, incremental processing, metrics, and metadata.

---

# 2. High-Level Architecture

```text
                         CSV DATA
                            |
                            v
                  +-------------------+
                  | File Discovery &  |
                  |      Router       |
                  +-------------------+
                            |
                  +---------+---------+
                  |                   |
                  v                   v
          +---------------+   +---------------+
          | Python Batch  |   |    PySpark    |
          +---------------+   +---------------+
                  |                   |
                  +---------+---------+
                            |
                            v
                    +---------------+
                    | MongoDB Raw   |
                    | orders_raw    |
                    +---------------+
                            |
                            v
                    +---------------+
                    | Data Quality  |
                    |   Rules       |
                    +---------------+
                       /         \
                      /           \
                   PASS           FAIL
                    |               |
                    v               v
          +----------------+  +------------------+
          | orders_        |  | orders_          |
          | validated      |  | quarantine       |
          +----------------+  +------------------+
                    |
                    v
             +-------------+
             |   Metrics   |
             +-------------+
                    |
                    v
             +-------------+
             |  Metadata   |
             +-------------+
3. File Discovery and Routing

The file router is implemented in:

src/file_router.py

The router calculates the input file size and chooses the processing engine.

Current threshold:

200 MB

Routing:

File size <= 200 MB
        |
        v
PYTHON_BATCH

File size > 200 MB
        |
        v
PYSPARK

Each route produces:

file_path
file_size_bytes
file_size_mb
threshold_mb
engine
reason
id_run

The generated id_run identifies the ingestion run.

4. Python Batch Ingestion

Implemented in:

src/batch_loader.py

The Python loader streams the CSV and processes records in batches.

Default:

BATCH_SIZE = 5000

Processing:

CSV
 |
 v
Read rows
 |
 v
Batch of 5000
 |
 v
MongoDB insert_many()
 |
 v
Next batch

This design avoids loading the complete input CSV into memory during raw ingestion.

Each raw document contains metadata such as:

id_run
source_file
source_row_number
ingested_at
engine_used
record_raw
5. PySpark Ingestion

Implemented in:

src/spark_loader.py

PySpark is selected when the input file exceeds the configured threshold.

The Spark loader:

Creates a SparkSession.
Applies an explicit raw schema.
Reads the CSV.
Determines the number of partitions.
Counts records.
Writes the data to MongoDB.
Reports elapsed time and throughput.

The raw schema keeps source fields as strings because normalization occurs during later quality processing.

6. MongoDB Architecture

MongoDB is the persistence layer for the pipeline.

Configured database:

midterm_data_pipeline

Main collections:

orders_raw
orders_validated
orders_quarantine
pipeline_metadata
6.1 Raw Collection
orders_raw

Purpose:

Preserve source ingestion.
Keep original source records.
Track pipeline run information.
Support traceability.

Important indexes:

id_run
record_raw.order_id
6.2 Validated Collection
orders_validated

Purpose:

Store the current validated business state.
Support idempotent updates.
Use order_id as the logical business key.

Unique index:

order_id

This ensures that the validated collection contains one current state per order.

6.3 Quarantine Collection
orders_quarantine

Purpose:

Store records that fail one or more quality rules.
Preserve the original source record.
Store the quality status and errors.
Prevent invalid records from entering the validated layer.

A quarantine document contains information such as:

id_run
ingested_at
quality_status
quality_errors
record_raw

The collection is created by MongoDB when the first failed record is inserted.

6.4 Metadata Collection
pipeline_metadata

Purpose:

Store pipeline execution metadata.
Track successful and failed runs.
Store metrics.
Store watermark information.

Important indexes include:

run_id
created_at
7. Data Quality Layer

Implemented in:

src/quality_rules.py
src/quality_analysis.py

The quality layer validates and normalizes source records.

The validation result contains:

quality_status
quality_errors
normalized_record

The pipeline separates records into:

                 Quality Rules
                      |
              +-------+-------+
              |               |
             PASS            FAIL
              |               |
              v               v
       normalized_record   original record
              |               |
              v               v
     orders_validated   orders_quarantine

The raw source data is not modified by the quality analysis.

8. Validated Persistence and Upsert

The MongoDB upsert logic is implemented in:

src/mongo_setup.py

The logical key is:

order_id

The operation uses MongoDB update/upsert behavior.

For incremental processing, classification is performed before the write.

The possible classifications are:

INSERT
UPDATE
UNCHANGED
9. Incremental Loader

Implemented in:

src/incremental_loader.py

The incremental loader compares Delta records against the current validated state.

Comparison metadata:

version
updated_at

Rules:

No existing record
        |
        v
INSERT

Newer version/timestamp
        |
        v
UPDATE

Same or older version/timestamp
        |
        v
UNCHANGED

The comparison key is:

(version, updated_at)

version is the primary ordering field.

updated_at is the tie-breaker.

10. Watermark

The incremental pipeline uses a watermark represented as:

(version, updated_at)

The previous watermark is loaded before processing.

Then:

Delta Records
      |
      v
Filter by previous watermark
      |
      v
Only newer records
      |
      v
Classification

After processing, the latest watermark is calculated and persisted.

The watermark is stored in:

pipeline_metadata

using a metadata document identified by:

_metadata_type = watermark
11. Path B ELT Orchestration

Implemented in:

src/elt_pipeline.py

The complete incremental flow is:

                 Delta Records
                       |
                       v
              Previous Watermark
                       |
                       v
              Filter by Watermark
                       |
                       v
                 Classification
                /       |       \
               /        |        \
          INSERT      UPDATE   UNCHANGED
               \        |        /
                \       |       /
                       v
                 MongoDB Write
                       |
                       v
                    Metrics
                       |
                       v
               New Watermark
                       |
                       v
              Pipeline Metadata

The orchestration also persists results to:

reports/results.json
12. Metrics Architecture

Implemented in:

src/metrics.py

Metrics track both execution and record-level results.

Examples:

run_id
used_engine
read_rows
loaded_raw
count_valid
count_quarantine
count_inserted
count_updated
count_unchanged
count_failed
seconds_elapsed
throughput
status
started_at
completed_at

Incremental runs additionally track watermark information.

13. Main Pipeline

The main entry point is:

src/main.py

Execution:

python -m src.main

The main pipeline coordinates the full/initial flow.

                 main.py
                    |
                    v
               File Router
                    |
          +---------+---------+
          |                   |
          v                   v
     Python Batch          PySpark
          |                   |
          +---------+---------+
                    |
                    v
               orders_raw
                    |
                    v
              Quality Rules
                    |
             +------+------+
             |             |
             v             v
          Valid           Fail
             |             |
             v             v
     orders_validated  orders_quarantine
             |
             v
          Metrics
             |
             v
          Metadata
14. Batch-Based Quality Processing

The quality stage in main.py processes the source CSV in batches.

The complete source file is not loaded into memory for quality processing.

The flow is:

CSV
 |
 v
Batch 1
 |
 +--> validate
 |       |
 |       +--> Validated
 |       |
 |       +--> Quarantine
 |
 v
Batch 2
 |
 +--> validate
 |
 v
...

The default batch size is:

5000
15. Verified Pipeline Run

A verified run was performed using:

python -m src.main --input data\samples\orders_sample.csv

The router selected:

File size: 41.77 MB
Threshold: 200 MB
Engine: PYTHON_BATCH

Raw ingestion:

100,000 records
20 batches
5,000 records per batch

Quality results:

Valid: 80,336
Quarantine: 19,664

Validated classification results:

INSERT: 79,876
UPDATE: 219
UNCHANGED: 241
FAILED: 0

Consistency checks:

80,336 + 19,664 = 100,000

and:

79,876 + 219 + 241 = 80,336

The pipeline completed with:

SUCCESS
16. Testing Architecture

The project uses:

pytest

The verified test suite result is:

50 passed

Tests cover:

Data Quality
Classification
Watermark
Idempotency
ELT Pipeline
Metadata
Metrics
Results

The test suite is executed with:

pytest -q
17. Idempotency

Idempotency is implemented using order_id as the logical key.

For validated records:

First occurrence
       |
       v
INSERT

Same record replayed
       |
       v
UNCHANGED

Newer version
       |
       v
UPDATE

This prevents duplicate current-state records in:

orders_validated

The unique MongoDB index on order_id provides an additional database-level constraint.

18. Separation of Responsibilities

The project intentionally separates responsibilities.

file_router.py
    -> Engine selection

batch_loader.py
    -> Python batch raw ingestion

spark_loader.py
    -> PySpark raw ingestion

quality_rules.py
    -> Validation and normalization

quality_analysis.py
    -> Quality analysis and reporting

mongo_setup.py
    -> MongoDB connection, indexes, upsert, metadata

incremental_loader.py
    -> Classification and watermark calculation

elt_pipeline.py
    -> Incremental ELT orchestration

metrics.py
    -> Pipeline metrics and result persistence

main.py
    -> Full pipeline orchestration

path_b_demo.py
    -> Incremental Path B demonstration

This separation prevents business logic from being unnecessarily duplicated between the full-load and incremental paths.

19. End-to-End Data Flow

The complete project can be represented as:

                         SOURCE CSV
                             |
                             v
                    +----------------+
                    | File Router    |
                    +----------------+
                             |
                +------------+------------+
                |                         |
                v                         v
         Python Batch                PySpark
                |                         |
                +------------+------------+
                             |
                             v
                        MongoDB Raw
                             |
                             v
                     Data Quality Rules
                             |
                 +-----------+-----------+
                 |                       |
                 v                       v
              PASS                     FAIL
                 |                       |
                 v                       v
        orders_validated         orders_quarantine
                 |
                 |
                 |       PATH B
                 |         ^
                 |         |
                 v         |
             Current State |
                 ^         |
                 |         |
          Incremental ELT -+
                 |
                 v
            Classification
                 |
        +--------+--------+
        |        |        |
      INSERT   UPDATE   UNCHANGED
        |        |        |
        +--------+--------+
                 |
                 v
              Metrics
                 |
          +------+------+
          |             |
          v             v
      results.json  pipeline_metadata
20. Final Architecture Principles

The implementation follows these principles:

Raw data is preserved separately from validated data.
Quality failures are isolated in quarantine.
order_id is the logical key for the validated state.
Incremental processing uses version and timestamp comparison.
Watermarks prevent reprocessing of older Delta records.
MongoDB indexes enforce important data constraints.
Metrics are recorded for each pipeline run.
Full-load and incremental processing are separated.
Python Batch is used for files within the configured threshold.
PySpark is available for files exceeding the configured threshold.
Automated tests verify the main pipeline components.