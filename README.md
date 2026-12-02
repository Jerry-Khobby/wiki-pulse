# wiki-pulse
Real-time and batch data platform on Wikipedia's live edit stream. Python services ingest events into Kafka, then Postgres. dbt models them, Airflow schedules the batch work, and results are served via a Go REST API and a Metabase dashboard.
