package dk.njordstream.ais.common;

import java.time.Instant;

public record VesselPositionEvent(
        Instant timestamp,
        String typeOfMobile,
        String mmsi,
        double latitude,
        double longitude,
        String navigationalStatus,
        Double rot,
        Double sog,
        Double cog,
        Integer heading,
        String imo,
        String callsign,
        String name,
        String shipType,
        String cargoType,
        Double width,
        Double length,
        String positionFixType,
        Double draught,
        String destination,
        Instant eta,
        String dataSourceType
) {
}
