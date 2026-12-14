package dk.njordstream.ais.ingestion;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dk.njordstream.ais.common.AisPositionValidation;
import dk.njordstream.ais.common.AisTopics;
import dk.njordstream.ais.common.VesselPositionEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class AisReplayService {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final AisCsvParser parser = new AisCsvParser();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong remaining = new AtomicLong();
    private volatile double speed = 1.0;
    private volatile long maximumRows;
    private volatile Future<?> replayFuture;

    @Value("${njordstream.replay.file:data/sample_ais_dk.csv}")
    private Path replayFile;

    public AisReplayService(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public synchronized void start() {
        start(0);
    }

    public synchronized void start(long limit) {
        if (running.compareAndSet(false, true)) {
            published.set(0);
            rejected.set(0);
            remaining.set(0);
            maximumRows = limit;
            replayFuture = Executors.newVirtualThreadPerTaskExecutor().submit(this::runReplay);
        }
    }

    public synchronized void stop() {
        running.set(false);
        if (replayFuture != null) {
            replayFuture.cancel(true);
        }
    }

    public synchronized void setSpeed(double newSpeed) {
        if (!Double.isFinite(newSpeed) || newSpeed < 0.0) {
            throw new IllegalArgumentException("Speed must be 0 (maximum throughput) or greater");
        }
        speed = newSpeed;
    }

    public AisReplayStatus status() {
        return new AisReplayStatus(running.get(), speed, published.get(), rejected.get(), remaining.get());
    }

    private void runReplay() {
        try (BufferedReader reader = Files.newBufferedReader(replayFile, StandardCharsets.UTF_8)) {
            String line;
            Instant previousEventTime = null;
            Instant wallStart = Instant.now();
            long lineCount = 0;
            while (running.get() && (line = reader.readLine()) != null
                    && (maximumRows == 0 || lineCount < maximumRows)) {
                lineCount++;
                AisCsvParser.ParsedRow row = parser.parse(line);
                if (row.isEmpty()) {
                    continue;
                }
                if (!row.isValid()) {
                    rejected.incrementAndGet();
                    kafkaTemplate.send(AisTopics.DEAD_LETTER, null,
                            "invalid_row=" + row.error() + ";line=" + line);
                    continue;
                }

                VesselPositionEvent event = row.event();
                if (AisPositionValidation.validate(event).isPresent()) {
                    rejected.incrementAndGet();
                    kafkaTemplate.send(AisTopics.DEAD_LETTER, event.mmsi(), line);
                    continue;
                }

                waitForReplayClock(previousEventTime, event.timestamp(), wallStart);
                try {
                    kafkaTemplate.send(AisTopics.RAW_POSITIONS, event.mmsi(),
                            objectMapper.writeValueAsString(event));
                    published.incrementAndGet();
                } catch (JsonProcessingException e) {
                    rejected.incrementAndGet();
                    kafkaTemplate.send(AisTopics.DEAD_LETTER, event.mmsi(), line);
                }
                previousEventTime = event.timestamp();
            }
            remaining.set(Math.max(0, lineCount - published.get() - rejected.get()));
        } catch (Exception e) {
            throw new IllegalStateException("Replay failed for " + replayFile, e);
        } finally {
            running.set(false);
        }
    }

    private void waitForReplayClock(Instant previousEventTime, Instant eventTime, Instant wallStart) {
        if (speed == 0.0 || previousEventTime == null) {
            return;
        }
        long eventGapMillis = Duration.between(previousEventTime, eventTime).toMillis();
        long replayGapMillis = Math.round(eventGapMillis / speed);
        if (replayGapMillis > 0) {
            try {
                Thread.sleep(replayGapMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                running.set(false);
            }
        }
    }
}
