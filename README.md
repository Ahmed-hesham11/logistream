# LogiStream

Real-time and batch logistics data pipeline built with Docker.

![LogiStream pipeline](docs/pipeline.jpeg)

## Stack
- **Streaming:** Courier/order simulator → Kafka → Flink → Grafana + HDFS Bronze
- **Batch:** NiFi → Spark → HDFS Silver/Gold, scheduled by Airflow
- **Lake:** HDFS (Bronze → Silver → Gold)
- **Serving:** PostgreSQL → Grafana dashboards

## Run
```bash
cp .env.example .env   # then edit values
docker compose up -d
docker cp streaming/flink_kpi.py flink-jobmanager:/tmp/
docker exec flink-jobmanager flink run -d -py /tmp/flink_kpi.py
python -u simulator/producer.py
```
Raw data (`data/raw/`) is not in the repo; add the Olist dataset there (see `scripts/load_olist.py`).
