COMPOSE := docker compose

.PHONY: up down build submit-flink-job seed-geofences

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

build:
	.\mvnw.cmd -q clean package

submit-flink-job:
	$(COMPOSE) exec flink-jobmanager ./bin/flink run -d -c dk.njordstream.ais.stream.AisStreamProcessor /opt/flink/usrlib/ais-stream-processor.jar

seed-geofences:
	@echo "Geofence seeding is implemented in Phase 3."
