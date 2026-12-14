package dk.njordstream.ais.ingestion;

public record AisReplayStatus(
        boolean running,
        double speed,
        long published,
        long rejected,
        long remaining
) {
}
