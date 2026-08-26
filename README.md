# Midterm Data Pipeline

A hybrid data pipeline for loading, validating, transforming, and incrementally processing order data using Python Batch, PySpark, MongoDB, and automated quality checks.

---

## 1. Project Overview

This project implements a hybrid ETL/ELT data pipeline for order data.

The pipeline supports:

- File discovery and automatic engine selection.
- Python Batch processing for smaller files.
- PySpark processing for larger files.
- MongoDB Raw storage.
- Data Quality validation and normalization.
- Quarantine of records that fail quality rules.
- Validated business-state storage.
- MongoDB upsert and idempotency.
- Incremental Delta processing.
- Watermark management.
- Pipeline metrics and metadata.
- Automated tests using pytest.

The project separates the full-load pipeline from the incremental Path B pipeline.

---

## 2. Architecture

The project has two main processing paths.

### Full / Initial Pipeline

```text
CSV File
   |
   v
File Discovery & Router
   |
   +----------------------+
   |                      |
   v                      v
PYTHON_BATCH            PYSPARK
   |                      |
   +----------+-----------+
              |
              v
        MongoDB Raw
              |
              v
       Data Quality Rules
          /          \
         /            \
        v              v
     PASS             FAIL
       |                |
       v                v
orders_validated   orders_quarantine
       |
       v
   Metrics / Metadata
Path B - Incremental Pipeline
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
   /      |       \
  /       |        \
INSERT   UPDATE   UNCHANGED
  \       |        /
   \      |       /
      v
MongoDB Validated
      |
      v
Metrics
      |
      v
New Watermark
      |
      v
Pipeline Metadata

Detailed architecture documentation is available in:

docs/architecture.md
3. Main Components
File Router
src/file_router.py

The router checks the input file size and selects the processing engine.

Current configuration:

Threshold = 200 MB

Routing rule:

file size <= 200 MB
    -> PYTHON_BATCH

file size > 200 MB
    -> PYSPARK

Each pipeline run receives a unique id_run.

Python Batch Loader
src/batch_loader.py

The Python loader:

Reads the CSV as a stream.
Processes records in configurable batches.
Uses insert_many().
Does not load the complete CSV into memory.
Stores raw records in MongoDB.

Default batch size:

5000 records
PySpark Loader
src/spark_loader.py

The PySpark loader is used for files larger than the configured threshold.

It:

Creates a SparkSession.
Uses an explicit raw CSV schema.
Reads CSV data using Spark.
Reports Spark partitions.
Writes records to MongoDB.
Reports processing throughput.
MongoDB Setup
src/mongo_setup.py

MongoDB is used as the main persistence layer.

The configured collections are:

orders_raw
orders_validated
orders_quarantine
pipeline_metadata

Important indexes include:

orders_validated
    unique order_id

orders_raw
    id_run
    record_raw.order_id

pipeline_metadata
    unique run_id
    created_at
Data Quality
src/quality_rules.py
src/quality_analysis.py

Quality processing validates and normalizes incoming order records.

A validation result contains:

quality_status
quality_errors
normalized_record

Records that pass validation can continue to the validated layer.

Records that fail one or more active quality rules are stored in:

orders_quarantine

The original raw record is preserved in quarantine together with its quality errors.

Incremental Loader
src/incremental_loader.py

The incremental loader implements the Delta classification logic.

Possible classifications:

INSERT
UPDATE
UNCHANGED

Comparison is based on:

version
updated_at

version is the primary ordering field and updated_at is the tie-breaker.

The loader also provides:

get_watermark()
filter_by_watermark()
ELT Pipeline
src/elt_pipeline.py

The incremental ELT orchestration performs:

Previous Watermark
        |
        v
Filter Delta
        |
        v
Classification
        |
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
Metadata
Metrics
src/metrics.py

Pipeline metrics include:

records_processed
records_inserted
records_updated
records_unchanged
records_failed
count_valid
count_quarantine
seconds_elapsed
throughput
status
watermark

Results are persisted to:

reports/results.json

Pipeline metadata is also stored in MongoDB.

4. Requirements

Recommended environment:

Python
MongoDB
PyMongo
python-dotenv
pytest
pandas
PySpark

Project dependencies are listed in:

requirements.txt

Install them with:

pip install -r requirements.txt
5. Environment Configuration

Create a .env file in the project root if custom configuration is required.

Example:

MONGODB_URI=mongodb://localhost:27017
MONGODB_DATABASE=midterm_data_pipeline

MONGODB_RAW_COLLECTION=orders_raw
MONGODB_VALIDATED_COLLECTION=orders_validated
MONGODB_QUARANTINE_COLLECTION=orders_quarantine

INPUT_FILE=data/orders_huge_mixed_quality.csv
SAMPLE_FILE=data/samples/orders_sample.csv

SMALL_FILE_THRESHOLD_MB=200
BATCH_SIZE=5000

The project also provides default values through:

config/settings.py
6. MongoDB

Make sure MongoDB is running locally or that MONGODB_URI points to an accessible MongoDB instance.

MongoDB can be initialized using:

python -m src.mongo_setup

The setup creates the required indexes.

7. Run the Main Pipeline

The main entry point is:

python -m src.main

The default input file is configured through:

INPUT_FILE

A different input file can be supplied:

python -m src.main --input data\samples\orders_sample.csv

The main pipeline performs:

File Router
    |
    v
Python Batch / PySpark
    |
    v
MongoDB Raw
    |
    v
Data Quality
    |
    +--> orders_validated
    |
    +--> orders_quarantine
    |
    v
Metrics / Metadata
8. Run Path B Demo

The incremental Path B demonstration can be executed with:

python -m src.path_b_demo

The demo covers:

Initial load.
Delta update and insert.
Replay of the same Delta.
Final validated state.

The replay test demonstrates idempotent behavior.

9. Run Tests

Run the complete test suite:

pytest -q

The current verified project state contains:

50 passed

The tests cover:

Data quality rules.
Record classification.
Incremental loading.
Watermark behavior.
MongoDB idempotency.
ELT pipeline behavior.
Metrics.
Metadata.
Result persistence.

Individual test groups can also be executed, for example:

pytest -q tests/test_metrics.py

or:

pytest -q tests/test_results.py
10. Verified Main Pipeline Run

The main pipeline was successfully tested using:

python -m src.main --input data\samples\orders_sample.csv

The router detected:

File size: 41.77 MB
Threshold: 200 MB
Engine: PYTHON_BATCH

Raw ingestion:

Records loaded: 100,000
Batches: 20
Batch size: 5,000
Raw ingestion time: 6.305 seconds

Data Quality results:

Quality records: 100,000
Valid records: 80,336
Quarantine records: 19,664

Validated persistence:

Inserted: 79,876
Updated: 219
Unchanged: 241
Failed: 0

The counts are consistent:

80,336 + 19,664 = 100,000

and:

79,876 + 219 + 241 = 80,336

The run completed with:

status: SUCCESS
11. MongoDB Result

After the verified run, MongoDB contained the expected project collections:

orders_raw
orders_validated
orders_quarantine
pipeline_metadata

The verified raw ingestion contained approximately:

100,000 documents

The validated collection contained approximately:

80,000 documents

and the quarantine collection contained approximately:

20,000 documents

The exact pipeline metrics are stored in:

reports/results.json
12. Project Structure
midterm-data-pipeline/
|
├── config/
│   └── settings.py
|
├── data/
│   ├── orders_huge_mixed_quality.csv
│   └── samples/
│       └── orders_sample.csv
|
├── docs/
│   └── architecture.md
|
├── reports/
│   ├── results.md
│   └── results.json
|
├── src/
│   ├── batch_loader.py
│   ├── create_small_sample.py
│   ├── elt_pipeline.py
│   ├── file_router.py
│   ├── incremental_loader.py
│   ├── main.py
│   ├── metrics.py
│   ├── mongo_setup.py
│   ├── path_b_demo.py
│   ├── quality_analysis.py
│   ├── quality_rules.py
│   ├── spark_loader.py
│   └── test_spark_mongodb.py
|
├── tests/
│   ├── test_classification.py
│   ├── test_cleaning_rules.py
│   ├── test_elt_pipeline.py
│   ├── test_idempotency.py
│   ├── test_metadata.py
│   ├── test_metrics.py
│   ├── test_results.py
│   └── test_watermark.py
|
├── .env.example
├── .gitignore
├── README.md
├── requirements.txt
└── reports/
13. Run Order

For a new environment, the recommended order is:

pip install -r requirements.txt

Start MongoDB, then:

python -m src.mongo_setup

Run the tests:

pytest -q

Run the main pipeline:

python -m src.main

Run the incremental demonstration:

python -m src.path_b_demo
14. Output Artifacts

The project produces:

reports/results.md
reports/results.json

MongoDB stores:

orders_raw
orders_validated
orders_quarantine
pipeline_metadata

These outputs provide both record-level persistence and pipeline-level execution metadata.