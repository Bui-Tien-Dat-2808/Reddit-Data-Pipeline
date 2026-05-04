# Reddit Data Pipeline

Production-style Reddit data pipeline built for a Data Engineer portfolio project. The pipeline ingests Reddit posts with PRAW, stores raw JSON in MinIO, processes them with PySpark into Parquet, loads curated data into PostgreSQL, transforms analytics tables with dbt, orchestrates everything with Airflow, and exposes the warehouse to Superset.

## Architecture

### Layers

- `domain/`: entities and use cases
- `application/`: business services
- `infrastructure/`: adapters for Reddit, MinIO, and PostgreSQL
- `interfaces/`: Airflow DAGs
- `shared/`: configuration and logging
- `dbt/`: analytics SQL models
- `scripts/`: local entrypoints for jobs

### End-to-end flow

1. `fetch_reddit_data`
   - Calls PRAW through `RedditApiClient`
   - Reads watermark from PostgreSQL metadata table
   - Fetches only posts newer than watermark and within the last 7 days
   - Writes staged JSON into `data/raw`
2. `upload_to_minio`
   - Uploads staged JSON into MinIO bronze layer
3. `process_silver_data`
   - Reads bronze JSON from MinIO with Spark
   - Removes low-quality rows and duplicates
   - Normalizes text and schema
   - Writes Parquet to the silver layer
4. `load_to_postgres`
   - Loads silver Parquet into PostgreSQL using Spark JDBC
5. `run_dbt_models`
   - Builds analytics tables for reporting

## Project Structure

```text
.
|-- application/
|-- dbt/
|-- docker/
|-- domain/
|-- infrastructure/
|-- interfaces/
|   `-- airflow/dags/
|-- scripts/
|-- shared/
|-- sql/init/
|-- .env.example
|-- docker-compose.yaml
|-- README.md
`-- requirements.txt
```

## Data Model

### Bronze

- Raw Reddit JSON in MinIO:
  - `s3://reddit-data-lake/bronze/reddit_posts/year=YYYY/month=MM/day=DD/*.json`

### Silver

- Cleaned Parquet in MinIO:
  - `s3://reddit-data-lake/silver/reddit_posts/`

### Gold

- PostgreSQL table:
  - `raw.fact_reddit_posts`

### Analytics tables from dbt

- `analytics.top_subreddits`
- `analytics.top_posts`
- `analytics.posts_over_time`

## Incremental Strategy

- Watermark stored in `metadata.pipeline_state`
- Fetch logic uses:
  - `max(last_created_at, now() - interval '7 days')`
- This ensures:
  - only recent data is ingested
  - already processed records are skipped on the next run

## Logging

Shared logger is defined in `shared/logging/logger.py`.

The pipeline logs these stages:

- Reddit fetch
- Bronze upload
- Silver processing
- PostgreSQL load
- dbt execution

## Setup

### 1. Prepare environment

```bash
cp .env.example .env
```

Fill in Reddit API credentials before running the stack.

### 2. Start the stack

```bash
docker compose up --build -d
```

### 3. Access services

- Airflow: `http://localhost:8080`
- MinIO Console: `http://localhost:9001`
- Superset: `http://localhost:8088`
- PostgreSQL: `localhost:5432`

## Airflow DAG

The DAG is located at:

- [reddit_pipeline_dag.py](/d:/Project/Project-Data-Engineer/Reddit%20Pipeline/interfaces/airflow/dags/reddit_pipeline_dag.py)

Schedule:

- Every 3 hours: `0 */3 * * *`

Tasks:

1. `fetch_reddit_data`
2. `upload_to_minio`
3. `process_silver_data`
4. `load_to_postgres`
5. `run_dbt_models`

The DAG contains orchestration only. All logic is delegated to application services and use cases.

## Running jobs manually

```bash
python scripts/fetch_reddit_data.py
python scripts/upload_bronze_data.py --file-path data/raw/reddit_posts_20260101T000000Z.json
python scripts/process_reddit_silver.py
python scripts/load_reddit_gold.py
python scripts/run_dbt_models.py
```

## Superset Dashboard

Recommended charts:

- Time-series line chart on `analytics.posts_over_time`
- Bar chart on `analytics.top_subreddits`
- Table or bar chart on `analytics.top_posts`

Superset connection example:

```text
postgresql+psycopg2://reddit:reddit@postgres:5432/reddit_dw
```

## Notes for CV

This project demonstrates:

- API ingestion with incremental strategy
- Data lake layering with MinIO
- Distributed transformation with PySpark
- Warehouse loading with JDBC
- Analytics modeling with dbt
- Workflow orchestration with Airflow
- BI integration with Superset
- Clean Architecture for maintainable data platforms
