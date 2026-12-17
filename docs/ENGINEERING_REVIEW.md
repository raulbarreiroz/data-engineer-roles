# Engineering review — baseline

Static inventory of the default branch and the three level branches on 2026-12-17. The baseline default branch contained only README.md; the existing labs remain intact. This is a preliminary engineering assessment, not a security certification or execution result.

| Branch | Tracked files | Implementation evidence | Gap |
| --- | ---: | --- | --- |
| junior | 11 | Daily sales ETL — CSV/API, Pandas, PostgreSQL or SQLite | Replace-mode destination; incremental upsert and reconciliation not implemented. |
| semi-senior | 9 | Server-log lakehouse — PySpark, Airflow DAG and local Parquet | Tiny sample and overwrite Parquet; Delta Lake, large-scale processing and managed orchestration not demonstrated. |
| senior | 13 | Clickstream mesh — file/Kafka producer, Python window simulation and Flink SQL sketch | Window simulator, no measured throughput or production watermark/offset recovery. |

## Baseline rubric (provisional, not a candidate score)

| Criterion | Earned | Maximum |
| --- | ---: | ---: |
| Technical accuracy | 15 | 25 |
| Depth and complexity | 14 | 20 |
| Runnable implementations (static evidence only) | 12 | 20 |
| Code quality | 6 | 10 |
| Documentation | 8 | 10 |
| Automated checks present | 0 | 10 |
| Presentation | 2 | 5 |
| Total | 57 | 100 |

Credit is limited to repository artifacts; no integration, external service, scale or deployment execution was verified. Zero automated-check credit means no meaningful executable test suite found in the baseline branch inventory. Scores are a subjective prioritization aid, not measured proficiency.

## Proposed iteration

Add incremental checkpoint orchestration, quarantine, source reconciliation, backfill and a Snowflake-specific integration in a separate environment.

Acceptance: documented fixtures, deterministic positive and negative assertions, failure semantics, explicit environmental limitations, and independently inspectable test results. The new portable lab is an initial bounded improvement; earlier branches still require individual integration and security validation.
