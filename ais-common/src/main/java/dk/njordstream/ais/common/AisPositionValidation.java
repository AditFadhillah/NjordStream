package dk.njordstream.ais.common;

import java.util.Optional;

public final class AisPositionValidation {
    private AisPositionValidation() {
    }

    public static Optional<String> validate(VesselPositionEvent event) {
        if (event == null) {
            return Optional.of("Event is null");
        }
        if (event.latitude() < -90.0 || event.latitude() > 90.0) {
            return Optional.of("Latitude outside -90..90");
        }
        if (event.longitude() < -180.0 || event.longitude() > 180.0) {
            return Optional.of("Longitude outside -180..180");
        }
        if (!event.mmsi().matches("\\d{9}")) {
            return Optional.of("MMSI must contain exactly 9 digits");
        }
        return Optional.empty();
    }
}
