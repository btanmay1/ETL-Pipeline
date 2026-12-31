# Multithreaded ETL Pipeline

**Reads, cleans and loads data at the same time, so a million rows take seconds and none get lost.**

![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square) ![SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat-square) ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=flat-square)

## How it works

```mermaid
flowchart LR
    S[CSV, JSON<br/>or SQL] --> E[Extract<br/>threads]
    E --> Q1[[Queue]]
    Q1 --> T[Transform<br/>threads]
    T --> Q2[[Queue]]
    Q2 --> L[Load<br/>threads]
    L --> D[(Database)]
```

All three stages run together. When a queue is full, the stage before it waits, so memory stays small whatever the file size.

## Build a pipeline in a few lines

```python
from etl.core.pipeline import Pipeline, PipelineConfig
from etl.extractors.file_extractors import CSVExtractor
from etl.loaders.loaders import SQLiteLoader
from etl.transformers.transformers import RequiredFieldsValidator, TypeCaster, DuplicateFilter, chain

report = (
    Pipeline(PipelineConfig(name="users"))
    .add_extractor(CSVExtractor("users.csv"))
    .add_transformer(chain(
        RequiredFieldsValidator(["id", "email"]),   # drop incomplete rows
        TypeCaster({"id": int}),                    # fix types
        DuplicateFilter(["email"]),                 # drop repeats
    ))
    .add_loader(SQLiteLoader("users.db", table="users"))
    .run()
)
print(report["metrics"])
```

## What it handles

| | |
|---|---|
| 📦 **Big files** | 1 million rows loaded in about 11 seconds on a 2-core machine |
| 🧹 **Dirty rows** | Validate, clean, cast, rename, enrich, de-duplicate |
| 🔁 **Flaky loads** | Retries failed batches |
| 🛑 **Failure and cancel** | Every thread stops cleanly |

## Run it

```bash
git clone https://github.com/btanmay1/ETL-Pipeline.git && cd ETL-Pipeline
pip install -r requirements.txt
python examples/csv_to_sqlite_pipeline.py
python -m pytest -q
```


📄 Rules, assumptions and full documentation: [docs/DETAILS.md](docs/DETAILS.md)
