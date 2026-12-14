# NjordStream

NjordStream is a local maritime telemetry project for replaying AIS (Automatic
Identification System) vessel positions and exploring their movements on a map.
It streams historical CSV data through Kafka and Apache Flink into Elasticsearch,
then visualizes the positions in Kibana Maps.

![Kibana map showing three vessels near Denmark](images/showcase1.png)

*Three vessels displayed in Kibana Maps using the time slider.*

## What works today

- Stream an AIS CSV without loading the entire file into memory.
- Validate positions and send rejected records to a dead-letter topic.
- Control replay speed and check replay status through a REST API.
- Index positions in Elasticsearch and explore them in Kibana Maps.
- Filter and colour vessels by MMSI and play through historical time ranges.

The current version replays historical data; it is **not a live AIS feed**.
Geofencing, dark-vessel detection and alert management are planned, not yet
implemented.

## How it works

```text
AIS CSV -> Spring Boot ingestion -> Kafka -> Apache Flink -> Elasticsearch
                                                                  |
                                                                  v
                                                            Kibana Maps
```

The stack runs locally with Docker Compose. PostgreSQL/PostGIS is included in
the infrastructure for future geofence and alert functionality.

![Kibana map showing vessel paths around Denmark](images/showcase2.png)

*A wider time window shows the vessels' movements across the day.*

## Getting started

You need Java 21, Docker Desktop with Compose, sufficient disk space and at
least 8 GB of RAM. The included Maven Wrapper handles the build. On an 8 GB
machine, start with a small dataset and close memory-intensive applications.

**Follow [SETUP.md](SETUP.md)** for the complete Windows walkthrough: build the
project, start the services, create Kafka topics, submit the Flink job, replay
data and configure the Kibana map. Submit the Flink job **before** replaying:
a newly submitted job reads from the latest Kafka offsets.

### Data

- [`data/sample_ais_dk.csv`](data/sample_ais_dk.csv): a synthetic test fixture.
- [`data/demo_single_vessel.csv`](data/demo_single_vessel.csv): a synthetic
  vessel with hourly positions over 24 hours.
- [`data/demo_three_vessels.csv`](data/demo_three_vessels.csv): three synthetic
  vessels with hourly positions over 24 hours.
- Real daily AIS CSVs are available from the
  [Danish Maritime Authority archive](https://aisdata.ais.dk/). Place a file in
  `data/`; large local CSV files are not committed. The default configured file
  is `data/aisdk-2026-12-10.csv`.

The ingestion file can be selected with `AIS_REPLAY_FILE` when starting the
container; see [SETUP.md](SETUP.md) for examples. A full daily file can contain
millions of records, so use a bounded replay first. For historical data, set
Kibana's time picker to the dates in the CSV; the application interprets CSV
timestamps as UTC, while Kibana may show local time.

## Local interfaces

| Service | Address | Purpose |
| --- | --- | --- |
| Kibana Maps | [localhost:5601/app/maps](http://localhost:5601/app/maps) | View vessel positions |
| Replay API / Swagger UI | [localhost:8082/swagger-ui.html](http://localhost:8082/swagger-ui.html) | Start, stop and control replay |
| Flink dashboard | [localhost:8081](http://localhost:8081) | Monitor the processing job |
| Kafka UI | [localhost:8080](http://localhost:8080) | Inspect the broker and topics |
| Elasticsearch | [localhost:9200](http://localhost:9200) | Search indexed positions |

<details>
<summary>More screenshots</summary>

**Replay API**

![Swagger UI showing the replay API endpoints](images/server.png)

**Flink dashboard**

![Apache Flink dashboard showing the running NjordStream processor](images/apache_flink.png)

**Kafka UI**

![Kafka UI showing the local broker](images/apache_kafka.png)

**Kibana data view**

![Kibana data view with the AIS positions index pattern and location field](images/NjordStream_data_1.png)

</details>

## Replay API

With the stack and Flink job running, for example:

```powershell
# Set maximum throughput before starting a bounded replay.
Invoke-RestMethod -Method Post -Uri "http://localhost:8082/api/replay/speed?value=0"
Invoke-RestMethod -Method Post -Uri "http://localhost:8082/api/replay/start?limit=10000"
Invoke-RestMethod -Uri "http://localhost:8082/api/replay"
```

The limit counts CSV lines, including the header. Use `limit=0` for the whole
file. Flink may still be indexing after replay has finished, and positions with
the same MMSI and timestamp overwrite the same Elasticsearch document.

## Project status

The v1 replay-to-map pipeline is available for local experimentation. The
planned next stages are geofence management, stateful entry/exit and signal-loss
detection, alert management and dashboards. See [Description.md](Description.md)
for the original specification and roadmap.
