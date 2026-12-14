# Project Specification: Real-Time Maritime AIS Telemetry & Geofence Platform - NjordStream

## 1. Project Overview & Goals
Build a local, Docker-orchestrated, event-driven distributed system that ingests, processes, stores, and visualizes real-time and high-speed replayed **Danish Maritime Authority (DMA) AIS (Automatic Identification System)** vessel telemetry.

The primary goal is to demonstrate senior-level proficiency in Java microservices, stateful stream processing, polyglot persistence, and clean architectural design using real-world, high-volume public maritime data.

### Data Source
* **Source:** Danish Maritime Authority (DMA) Open AIS Data (`aisdata.ais.dk` / `dma.dk`).
* **Format:** Daily CSV files containing millions of vessel position reports (`# Timestamp`, `Type of mobile`, `MMSI`, `Latitude`, `Longitude`, `Navigational status`, `ROT`, `SOG`, `COG`, `Heading`, `IMO`, `Callsign`, `Name`, `Ship type`, `Cargo type`, `Width`, `Length`, `Type of position fixing device`, `Draught`, `Destination`, `ETA`, `Data source type`).
* **Volume Profile:** ~10+ million records per day (~500 MB compressed CSV). The ingestion service must support streaming historical CSVs at configurable replay speeds (`1x`, `10x`, `100x`, or `MAX_THROUGHPUT`) to simulate live traffic bursts.

---

## 2. Technology Stack
* **Language & Runtime:** Java 21 (Records, Virtual Threads where appropriate, Pattern Matching)
* **Build Tool:** Maven (Multi-module project)
* **Microservices Framework:** Spring Boot 3.3+ (Spring Web, Spring Data JPA, Spring Kafka, Spring Validation, SpringDoc OpenAPI / Swagger UI)
* **Message Broker:** Apache Kafka (KRaft mode, no ZooKeeper) + Kafka UI
* **Stream Processing Engine:** Apache Flink 1.19+ (Java `DataStream` API)
* **Relational Database:** PostgreSQL 16 (with PostGIS extension for geospatial geofence definitions and alert persistence)
* **Search & Visualization:** Elasticsearch 8.x + Kibana (for `geo_point` vessel tracks, live maps, and operational search)
* **Infrastructure & Local Orchestration:** Docker Compose, Makefile

---

## 3. System Architecture & Data Flow

```text
[DMA AIS CSV Dataset]
       │
       ▼
┌─────────────────────────┐      Kafka: `ais.positions.raw`      ┌──────────────────────────────┐
│  ais-ingestion-service  │ ───────────────────────────────────► │                              │
│  (Spring Boot + Swagger)│                                      │   ais-stream-processor       │
└─────────────────────────┘                                      │   (Apache Flink - Java)      │
                                                                 │                              │
┌─────────────────────────┐      Kafka: `geofences.rules`        │   - Event-Time & Watermarks  │
│  ais-geofence-service   │ ───────────────────────────────────► │   - Keyed Vessel State       │
│  (Spring Boot + PG)     │         (Compacted Topic)            │   - Broadcast Geofence State │
└─────────────────────────┘                                      └──────┬────────────────┬──────┘
                                                                        │                │
                         Kafka: `ais.alerts.triggered`                  │                │ Elasticsearch Sink
                     ┌──────────────────────────────────────────────────┘                ▼
                     ▼                                                        ┌─────────────────────────┐
       ┌──────────────────────────┐                                           │  Elasticsearch & Kibana │
       │  ais-alert-service       │                                           │  (Live Map & Search)    │
       │  (Spring Boot + PG)      │                                           └─────────────────────────┘
       └──────────────────────────┘
```

### Module Breakdown (Maven Multi-Module)
1. **`ais-common`**: Shared domain events (Java `record` classes), Kafka topic constants, DTOs, and geospatial utility helpers (Haversine distance, polygon containment).
2. **`ais-ingestion-service`** (Spring Boot):
   * Streams DMA AIS CSV files line-by-line (supports `.csv` and `.zip` without loading entire files into memory).
   * Cleans/validates malformed coordinates (`Lat > 90` or `Lon > 180`) and invalid 9-digit MMSI numbers; routes bad rows to `ais.positions.dlq`.
   * Implements a configurable replay clock to stream historical timestamps at `1x` to `100x` speed.
   * Exposes Swagger UI (`http://localhost:8082/swagger-ui.html`) with endpoints to start/stop replay, adjust speed, and view throughput metrics.
3. **`ais-stream-processor`** (Apache Flink):
   * **Source 1:** Consumes `ais.positions.raw` with `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(15))` using the AIS event timestamp.
   * **Source 2 (v2):** Consumes `geofences.rules` as a Broadcast Stream.
   * **Stateful Processing:**
     * Enriches and indexes vessel positions (`location: { lat, lon }`) into Elasticsearch (`ais-positions-YYYY.MM.dd`) for live Kibana Map visualization.
     * **Geofence Breach Detection (`KeyedBroadcastProcessFunction`):** Evaluates vessel coordinates against active broadcasted geofences and tracks `isInsideZone` in `ValueState<Boolean>` to emit entry/exit alerts without duplicate spam.
     * **Dark Vessel / Signal Loss Detection:** Uses Flink Event-Time Timers (`ctx.timerService().registerEventTimeTimer(...)`) to flag vessels that stop transmitting AIS signals for >15 minutes while moving at >5 knots.
   * **Sinks:** Writes enriched telemetry to Elasticsearch and publishes triggered alerts to Kafka topic `ais.alerts.triggered`.
4. **`ais-geofence-service`** (Spring Boot + PostgreSQL):
   * REST API (with Swagger UI) to manage maritime geofences (e.g., *Øresund Bridge Security Zone*, *Port of Copenhagen Approach*, *Stevns Klint Coastal Zone*).
   * Persists geofence polygons in PostgreSQL and publishes changes to compacted Kafka topic `geofences.rules`.
5. **`ais-alert-service`** (Spring Boot + PostgreSQL):
   * Consumes `ais.alerts.triggered` from Kafka, persists alerts in PostgreSQL (`OPEN`, `ACKNOWLEDGED`, `RESOLVED`), and exposes paginated REST endpoints.

---

## 4. Engineering Standards & Best Practices
Agents generating code for this repository MUST adhere to the following rules:

1. **Clean Architecture & Idiomatic Java 21:**
   * Use immutable Java `record`s for all Kafka events, DTOs, and Flink state objects.
   * Keep domain logic decoupled from framework annotations.
   * Avoid `null` returns; use `Optional` for service/repository lookups.
2. **Resilience & Data Quality:**
   * Validate coordinates (`-90 <= lat <= 90`, `-180 <= lon <= 180`), 9-digit MMSI format, and timestamp parsing before publishing to Kafka. Route invalid records to `ais.positions.dlq`.
   * Configure Flink checkpointing (`env.enableCheckpointing(10_000)`) with `CheckpointingMode.EXACTLY_ONCE`.
3. **Testing Requirements:**
   * **Flink Unit Tests:** Use `KeyedOneInputStreamOperatorTestHarness` and `KeyedBroadcastOperatorTestHarness` to verify out-of-order events, geofence transitions, and event-time timers without a running cluster.
   * **Integration Tests:** Use **Testcontainers** (`KafkaContainer`, `PostgreSQLContainer`, `ElasticsearchContainer`) for Spring Boot service tests.
4. **Documentation & ADRs:**
   * Maintain `docs/adr/` with Architecture Decision Records explaining:
     * `001-flink-vs-kafka-streams.md` (Why Flink was chosen for event-time timers and broadcast state).
     * `002-polyglot-persistence.md` (Why PostgreSQL handles transactional rules/alerts while Elasticsearch powers high-volume geo-point telemetry).

---

## 5. Implementation Roadmap (Step-by-Step for Agents)

### Phase 1: Local Infrastructure & Project Skeleton
* [ ] Initialize multi-module Maven `pom.xml` with Java 21, Spring Boot 3.3, SpringDoc OpenAPI, and Apache Flink 1.19 dependencies.
* [ ] Create `docker-compose.yml` containing:
  * `kafka` (Apache Kafka in KRaft mode) + `kafka-ui` (`:8080`)
  * `flink-jobmanager` & `flink-taskmanager` (`:8081`)
  * `postgres` (PostgreSQL 16 + PostGIS, `:5432`)
  * `elasticsearch` (`:9200`) & `kibana` (`:5601`, single-node dev config with security disabled)
* [ ] Create a `Makefile` with targets: `up`, `down`, `build`, `submit-flink-job`, `seed-geofences`.
* [ ] Create a realistic test CSV (`data/sample_ais_dk.csv`) with 500 real-format DMA AIS rows (vessels moving through Øresund and Køge Bugt) for instant local testing.

### Phase 2: v1 MVP — Live Ship Map Pipeline (End-to-End)
* [ ] Implement `ais-common` event records (`VesselPositionEvent`).
* [ ] Implement `ais-ingestion-service` with streaming CSV reader, replay speed multiplier, DLQ handling, and Swagger UI (`:8082/swagger-ui.html`).
* [ ] Implement basic `ais-stream-processor` in Flink reading `ais.positions.raw` with event-time watermarks and sinking enriched `geo_point` documents into Elasticsearch.
* [ ] Create an Elasticsearch index template (`config/elasticsearch/ais-positions-template.json`) mapping `location` as `geo_point`.
* [ ] Verify v1 locally by replaying `data/sample_ais_dk.csv` and plotting live moving vessels on Kibana Maps (`:5601`).

### Phase 3: v2 — Stateful Geofencing & Dark Vessel Detection
* [ ] Implement `ais-geofence-service` (`:8083`) with Flyway migrations, PostgreSQL persistence, Swagger UI, and Kafka publisher to compacted topic `geofences.rules`.
* [ ] Upgrade `ais-stream-processor` with `KeyedBroadcastProcessFunction` to evaluate live positions against dynamic geofences and register event-time timers for dark-vessel detection.
* [ ] Write Flink TestHarness unit tests covering geofence entry/exit and signal-loss timers.

### Phase 4: Alert Management, Dashboards & Polish
* [ ] Implement `ais-alert-service` (`:8084`) consuming `ais.alerts.triggered` into PostgreSQL with REST + Swagger endpoints.
