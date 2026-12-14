package dk.njordstream.ais.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dk.njordstream.ais.common.AisTopics;
import dk.njordstream.ais.common.VesselPositionEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

public class AisStreamProcessor {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule());
    private static final DateTimeFormatter INDEX_DATE =
            DateTimeFormatter.ofPattern("yyyy.MM.dd").withZone(ZoneOffset.UTC);

    public static void main(String[] args) throws Exception {
        String kafkaBootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092");
        String elasticsearchUrl = System.getenv().getOrDefault("ELASTICSEARCH_URL", "http://elasticsearch:9200");

        installIndexTemplate(elasticsearchUrl);

        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.enableCheckpointing(10_000, CheckpointingMode.EXACTLY_ONCE);
        environment.getCheckpointConfig().setCheckpointStorage(
                System.getenv().getOrDefault("FLINK_CHECKPOINT_STORAGE", "file:///tmp/flink-checkpoints"));

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setTopics(AisTopics.RAW_POSITIONS)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        environment.fromSource(
                        source,
                        WatermarkStrategy
                                .<String>forBoundedOutOfOrderness(Duration.ofSeconds(15))
                                .withTimestampAssigner((value, timestamp) -> parseEvent(value).timestamp().toEpochMilli()),
                        "AIS Kafka source")
                .map(AisStreamProcessor::parseEvent)
                .addSink(new ElasticsearchPositionSink(elasticsearchUrl));

        environment.execute("NjordStream AIS v1 Processor");
    }

    static VesselPositionEvent parseEvent(String json) {
        try {
            return OBJECT_MAPPER.readValue(json, VesselPositionEvent.class);
        } catch (Exception e) {
            throw new IllegalArgumentException("Unable to deserialize vessel position", e);
        }
    }

    private static void installIndexTemplate(String elasticsearchUrl) throws Exception {
        String template = """
                {
                  "index_patterns":["ais-positions-*"],
                  "template":{"mappings":{"properties":{
                    "location":{"type":"geo_point"},
                    "mmsi":{"type":"keyword"},
                    "timestamp":{"type":"date"},
                    "sog":{"type":"double"},
                    "cog":{"type":"double"},
                    "heading":{"type":"integer"}
                  }}}},
                  "priority":100
                }
                """;
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(elasticsearchUrl + "/_index_template/ais-positions"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(template))
                .build();
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() >= 300) {
            throw new IllegalStateException("Elasticsearch template installation failed: " + response.body());
        }
    }

    private static class ElasticsearchPositionSink extends RichSinkFunction<VesselPositionEvent> {
        private final String elasticsearchUrl;
        private transient HttpClient httpClient;

        private ElasticsearchPositionSink(String elasticsearchUrl) {
            this.elasticsearchUrl = elasticsearchUrl;
        }

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            httpClient = HttpClient.newHttpClient();
        }

        @Override
        public void invoke(VesselPositionEvent event, Context context) throws Exception {
            String index = "ais-positions-" + INDEX_DATE.format(event.timestamp());
            String documentId = event.mmsi() + "-" + event.timestamp().toEpochMilli();
            String document = OBJECT_MAPPER.writeValueAsString(new VesselPositionDocument(
                    event.timestamp().toString(),
                    event.mmsi(),
                    new GeoPoint(event.latitude(), event.longitude()),
                    event.sog(),
                    event.cog(),
                    event.heading(),
                    event.name(),
                    event.shipType(),
                    event.destination()));

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(elasticsearchUrl + "/" + index + "/_doc/" + documentId))
                    .header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString(document))
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 300) {
                throw new IllegalStateException("Elasticsearch indexing failed: " + response.body());
            }
        }
    }

    private record GeoPoint(double lat, double lon) {
    }

    private record VesselPositionDocument(
            String timestamp,
            String mmsi,
            GeoPoint location,
            Double sog,
            Double cog,
            Integer heading,
            String name,
            String shipType,
            String destination
    ) {
    }
}
