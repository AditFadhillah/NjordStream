# NjordStream setup: view vessel positions

NjordStream currently uses **Kibana Maps** as its web view; there is no separate
application frontend yet. The map shows historical AIS positions as they are
replayed, not a live AIS feed.

## 1. Prerequisites

- Windows, Java 21, and Docker Desktop with Linux containers.
- Docker Desktop must be running. The first build and image downloads require internet access.
- The real DMA file at `data\aisdk-2026-12-10.csv`. It is not committed to Git.
- Free disk space for Docker images, Kafka data, and Elasticsearch indexes. On an
  8 GB machine, close memory-intensive applications and start with a small replay.

Open PowerShell in the project root (the folder containing `docker-compose.yml`).
Check the prerequisites:

```powershell
java -version
docker version
docker compose version
Test-Path .\data\aisdk-2026-12-10.csv
```

The final command should return `True`. If `docker` is not recognized and Docker
Desktop is installed in your user profile, add its CLI to the current PowerShell
session and retry:

```powershell
$env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
docker version
```

This PATH change lasts only for the current terminal. The Docker server must also
be running.

## 2. Build and start the services

Run these commands from the project root:

```powershell
.\mvnw.cmd clean package
docker compose up -d --build
docker compose ps
```

Wait for the services to start; Kibana and Elasticsearch can take a few minutes.
Check these addresses in a browser:

- Kibana: <http://localhost:5601>
- Flink dashboard: <http://localhost:8081>
- Kafka UI: <http://localhost:8080>
- Ingestion API documentation: <http://localhost:8082/swagger-ui.html>

## 3. Start the Flink job

Create the Kafka topics if they do not already exist:

```powershell
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic ais.positions.raw --partitions 3 --replication-factor 1
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic ais.positions.dlq --partitions 1 --replication-factor 1
```

If Kafka is still starting, wait and retry. Check for an existing job:

```powershell
docker compose exec flink-jobmanager ./bin/flink list
```

If **NjordStream AIS v1 Processor** is not already running, submit it:

```powershell
docker compose exec flink-jobmanager ./bin/flink run -d -c dk.njordstream.ais.stream.AisStreamProcessor /opt/flink/usrlib/ais-stream-processor.jar
```

Open the Flink dashboard and wait until the job and its tasks show **Running**.
Start the job **before** replay: a newly submitted job reads from the latest
Kafka offsets and will not automatically index earlier messages.

## 4. Replay a small portion of the real data

Set maximum replay speed, then process the first 10,000 lines. The limit includes
the CSV header:

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8082/api/replay/speed?value=0"
Invoke-RestMethod -Method Post -Uri "http://localhost:8082/api/replay/start?limit=10000"
Invoke-RestMethod -Uri "http://localhost:8082/api/replay"
```

Repeat the status command until `running` is `False`. Some rows can be rejected,
for example because their MMSI is not nine digits. Allow time for Flink to index
the published messages, then check:

```powershell
Invoke-RestMethod -Uri "http://localhost:9200/ais-positions-*/_count"
```

The document count need not match the published count: positions with the same
MMSI and timestamp use the same Elasticsearch document ID. Indexes from earlier
replays also remain in Elasticsearch.

## 5. Create the Kibana map

1. Open <http://localhost:5601>. If Kibana is not ready, wait and refresh.
2. Open **Stack Management → Data Views → Create data view**.
3. Use `ais-positions-*` as the index pattern, select `timestamp` as the time
   field, and save the data view.
4. Leave Stack Management by opening <http://localhost:5601/app/maps>, or use
   Kibana's top search bar to find **Maps**. Select **Create map**, then add a
   **Documents** layer using the data view and the `location` geo-point field.
   Save the map if you want to reuse it.
5. Set the time picker to an **absolute** range covering **10 December 2026**,
   then refresh and zoom to Denmark. A relative range such as “Last 15 minutes”
   will not show the historical positions.

The positions appear as points. Replaying a larger portion adds more data, but
the current map is not an animated live-vessel frontend.

## Try a one-vessel, full-day demo

`data\demo_single_vessel.csv` contains **synthetic**, not real AIS data: one
position every hour over 24 hours for vessel `999000001`. With the stack and the
Flink job already running, choose the demo file and restart only ingestion:

```powershell
$env:AIS_REPLAY_FILE = "/app/data/demo_single_vessel.csv"
docker compose up -d --no-deps --force-recreate ais-ingestion-service
```

Wait for the ingestion API to start, then replay all 25 positions:

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8082/api/replay/speed?value=0"
Invoke-RestMethod -Method Post -Uri "http://localhost:8082/api/replay/start"
Invoke-RestMethod -Uri "http://localhost:8082/api/replay"
```

After the replay completes, allow Flink time to index the events. In Kibana Maps,
search for `mmsi : "999000001"` to hide the real vessels. Set the absolute time
range to 10–12 December 2026; the application interprets timestamps as UTC, so
Kibana may display them in your local time. Click the clock/play icon in the
left toolbar and play the time slider. Choose a time slice wide enough to include
the hourly points. You can also add a **Tracks** layer grouped by `mmsi`.

To add another synthetic vessel, add rows with a different nine-digit MMSI,
preserving the CSV columns and timestamp order across all vessels, then replay
again. To return to the real file in this PowerShell session:

```powershell
Remove-Item Env:\AIS_REPLAY_FILE
docker compose up -d --no-deps --force-recreate ais-ingestion-service
```

## Three vessels with different colours

`data\demo_three_vessels.csv` holds three synthetic vessels (`999000001`,
`999000002`, `999000003`), hourly over 24 hours. Use it exactly like the
one-vessel demo, but with `AIS_REPLAY_FILE = "/app/data/demo_three_vessels.csv"`,
and set speed to `0` **before** starting the replay (otherwise it paces in real time).

In Kibana Maps, remove the search filter or use `mmsi : 999000001 or mmsi : 999000002 or mmsi : 999000003`.
Then edit the documents layer:

1. **Layer style** > **Fill color** > change **Solid** to **By value**.
2. Select the field `mmsi` (use `mmsi` as a category; if it is not offered, use the keyword field).
3. Pick a colour palette; each vessel gets its own colour.
4. Optionally add a **Tracks** layer grouped by `mmsi` to draw each path.

## Stop and troubleshoot

Stop an active replay without stopping the services:

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8082/api/replay/stop"
```

Stop the stack when finished:

```powershell
docker compose down
```

This leaves the named PostgreSQL and Elasticsearch volumes intact. A stopped
Flink job must be submitted again after bringing the stack back up.

If something fails, check `docker compose ps`, then inspect the relevant service:

```powershell
docker compose logs --tail=100 ais-ingestion-service
docker compose logs --tail=100 flink-jobmanager flink-taskmanager
docker compose logs --tail=100 elasticsearch kibana
```

For an empty map, check the document count, data view, `location` field, and
absolute time range. If a service has exited or runs out of memory, inspect its
logs and Docker Desktop's resource settings before retrying. Avoid a full-file
replay (`limit=0`) until the machine's memory and disk capacity have been assessed.
