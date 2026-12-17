# Data engineering

A technical knowledge base organized by role and increasing engineering complexity. Independent labs demonstrate design decisions, implementations and trade-offs; they are not production systems or claims of professional seniority.

[Portfolio](https://raulbarreiroz.github.io/portfolio-design-lab/) · [Engineering standard](docs/ENGINEERING_STANDARD.md)

## Explore the labs

| Level | Project | Setup |
| --- | --- | --- |
| [junior](https://github.com/raulbarreiroz/data-engineer-roles/tree/junior) | Daily sales ETL — CSV/API, Pandas, PostgreSQL or SQLite | [Run instructions](https://github.com/raulbarreiroz/data-engineer-roles/blob/junior/SETUP.md) |
| [semi-senior](https://github.com/raulbarreiroz/data-engineer-roles/tree/semi-senior) | Server-log lakehouse — PySpark, Airflow DAG and local Parquet | [Run instructions](https://github.com/raulbarreiroz/data-engineer-roles/blob/semi-senior/SETUP.md) |
| [senior](https://github.com/raulbarreiroz/data-engineer-roles/tree/senior) | Clickstream mesh — file/Kafka producer, Python window simulation and Flink SQL sketch | [Run instructions](https://github.com/raulbarreiroz/data-engineer-roles/blob/senior/SETUP.md) |

## Portable reference implementation

Transactional, replay-safe incremental ingestion of synthetic sensor records into SQLite.

Run from the repository root:

```sh
python3 -m unittest discover -s lab -p "test_*.py"
```

- [Implementation](lab/pipeline.py)
- [Tests](lab/test_pipeline.py)

Synthetic records; checkpoint is a maximum observed revision, not proof that all preceding records arrived. Extraction must use source-specific pagination/watermarks, reconcile missing revisions, and retry failed batches. Single writer SQLite, no Airflow/Snowflake claim.

## Engineering considerations

- **junior:** Replace-mode destination; incremental upsert and reconciliation not implemented.
- **semi-senior:** Tiny sample and overwrite Parquet; Delta Lake, large-scale processing and managed orchestration not demonstrated.
- **senior:** Window simulator, no measured throughput or production watermark/offset recovery.

[Engineering review and next improvements](docs/ENGINEERING_REVIEW.md).
