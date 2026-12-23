# LogiStream

An end-to-end logistics data platform running entirely in Docker. It combines a **real-time streaming pipeline** (orders and courier GPS events) with a **scheduled batch pipeline** (Silver/Gold analytics) on top of a Hadoop data lake, and serves live and historical KPIs to Grafana.

![LogiStream pipeline](docs/pipeline.jpeg)

## Architecture

| Layer | Technology | Role |
|---|---|---|
| Sources | Python simulator, CSV files, PostgreSQL | Order/status events, courier GPS, reference data (hubs, zones) |
| Ingestion (stream) | Apache Kafka | Topics `orders.events`, `courier.locations`, `delivery.events` |
| Ingestion (batch) | Apache NiFi | Loads reference files into HDFS |
| Stream processing | Apache Flink (PyFlink) | Event-time windows and watermarks, live KPIs, raw archive |
| Batch processing | Apache Spark | Builds Silver and Gold datasets |
| Data lake | HDFS (Hadoop) | Bronze (raw) → Silver (cleaned) → Gold (aggregated), Parquet |
| Orchestration | Apache Airflow | Schedules the batch jobs |
| Serving | PostgreSQL | Analytics tables read by dashboards |
| Dashboards | Grafana | Real-time and historical views |

## Data flow

**Streaming (real time)**
1. [simulator/producer.py](simulator/producer.py) replays the Olist orders dataset as a live event stream: order status changes and periodic courier GPS pings, written to Kafka. It keeps its position in `state.json`, so it can resume after a restart.
2. [streaming/flink_kpi.py](streaming/flink_kpi.py) reads Kafka with event-time watermarks and writes to PostgreSQL (upserts):
   - `kpi_zone_5m`: orders created / delivered per zone in 5-minute windows
   - `kpi_couriers_5m`: active couriers per 5-minute window
   - `live_courier_positions`: latest position per courier, for the live map
   It also archives the same events to HDFS **Bronze** (JSON files partitioned by date and hour). [streaming/flink_bronze.py](streaming/flink_bronze.py) is the Bronze-only variant.

**Batch (daily at 05:00 Cairo time, Airflow DAG `logistream_batch`)**

```
silver  →  gold  →  backup_gold_table  →  load_gold_pg  →  check_rows
```
- [silver_job.py](spark/apps/silver_job.py): reads Bronze, parses timestamps, drops invalid rows and **deduplicates** (keeps the newest event per key), writes partitioned Parquet.
- [gold_job.py](spark/apps/gold_job.py): per zone per day, orders created / assigned / delivered, average assignment and delivery time, active couriers, joined with the hubs and zones reference data.
- `backup_gold_table`: `pg_dump` of `gold_zone_daily` before it is overwritten.
- [load_gold_pg.py](spark/apps/load_gold_pg.py): loads Gold into PostgreSQL table `gold_zone_daily`.
- `check_rows`: fails the run if the loaded table is empty.

The DAG is defined in [airflow/dags/logistream_batch.py](airflow/dags/logistream_batch.py).

## Dashboards

**Real-time streaming dashboard (Grafana):** live courier positions on a map, active couriers in 5-minute windows, courier capacity, delivery rate and orders by zone.

![Real-time dashboard](docs/dashboard-realtime.png)

**Gold historical dashboard (Grafana):** the Olist dataset for 12 to 20 November 2018, showing orders per day, orders by customer state, created vs assigned vs delivered per day, and active couriers per day.

![Gold historical dashboard](docs/dashboard-gold-historical.png)

## Repository layout

```
airflow/        Dockerfile and the batch DAG
flink/          Flink image (PyFlink + connectors)
hadoop/         HDFS configuration
nifi/           NiFi Hadoop client config
spark/apps/     Silver, Gold, load and data-check jobs
streaming/      Flink jobs (KPIs + Bronze)
simulator/      Event producer (orders + courier GPS)
scripts/        load_olist.py: loads the Olist CSVs into PostgreSQL (schema ops)
data/reference/ Hubs and zones reference CSVs
docs/           Architecture diagram
docker-compose.yml, .env.example
```

## Getting started

**Prerequisites:** Docker Desktop with about 8 GB of RAM available, Python 3.10+ (for the simulator).

1. **Configure.** Copy the environment file and edit values and ports as needed:
   ```bash
   cp .env.example .env
   ```
2. **Add the data.** Download the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and put the CSVs in `data/raw/olist/` (not stored in this repo).
3. **Start the stack.**
   ```bash
   docker compose up -d
   ```
4. **Submit the Flink job.**
   ```bash
   docker cp streaming/flink_kpi.py flink-jobmanager:/tmp/flink_kpi.py
   docker exec flink-jobmanager flink run -d -py /tmp/flink_kpi.py
   ```
5. **Start the simulator.**
   ```bash
   pip install pandas numpy kafka-python
   python -u simulator/producer.py
   ```
6. **Run the batch pipeline.** Enable and trigger `logistream_batch` in Airflow.

### Web UIs (default ports, configurable in `.env`)

| Service | Port |
|---|---|
| Grafana | 3000 |
| Airflow | 8089 |
| Kafka UI | 8080 |
| Flink | 8082 |
| Spark master | 8080 |
| NiFi | 8090 |
| HDFS NameNode | 9870 |
| Serving PostgreSQL | 5433 |

Ports in `.env` can differ from these defaults; if two services collide on a port, change it there.

## Design notes

- **Exactly-once-ish ingestion.** Flink checkpoints every 30 s. After a restart, replayed events can land in Bronze twice, so Silver deduplicates them.
- **Event time, not processing time.** Windows use event timestamps with a 1-minute watermark; idle Kafka partitions time out after 10 s so they do not stall the watermark.
- **Idempotent serving.** Flink sinks upsert on primary keys, and the batch job overwrites Silver, Gold and `gold_zone_daily`, so reruns are safe.
- **Demo timing.** The simulator compresses delays (`DURATION_SCALE = 0.3`) so dashboards move quickly. Set it to `1.0` for realistic timing.

## Restarting after a stop

Restart containers with `docker start` rather than `docker compose down`. When resubmitting the Flink job, **do not restore from a savepoint**: on a single-DataNode HDFS, appending to in-progress Bronze files fails ("Failed to replace a bad datanode"). Submit the job fresh; Silver removes any replayed rows.

## Security note

Passwords in `docker-compose.yml` and the Flink/Spark jobs (`logistream`, `airflow`, `change-me-please`) are **demo values for local use only**. Change them before exposing any service, and never commit your real `.env`.
