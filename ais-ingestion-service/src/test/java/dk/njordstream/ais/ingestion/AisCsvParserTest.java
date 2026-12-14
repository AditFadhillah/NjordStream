package dk.njordstream.ais.ingestion;

import dk.njordstream.ais.common.AisPositionValidation;
import dk.njordstream.ais.common.VesselPositionEvent;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class AisCsvParserTest {
    private final AisCsvParser parser = new AisCsvParser();

    @Test
    void parsesDmaFormatRowAndValidatesMmsiAndCoordinates() {
        String line = "2026-12-13 00:00:00,Class A,219000000,55.420000,12.200000,Under way using engine,0,10.5,180,90,992100123,DK123,Vessel 1,Cargo,General cargo,16,80,GPS,6.2,COPENHAGEN,2026-12-14 08:00:00,TERMINAL";

        AisCsvParser.ParsedRow row = parser.parse(line);

        assertThat(row.isValid()).isTrue();
        assertThat(row.event().mmsi()).isEqualTo("219000000");
        assertThat(AisPositionValidation.validate(row.event())).isEmpty();
    }

    @Test
    void rejectsInvalidCoordinates() {
        VesselPositionEvent event = new VesselPositionEvent(
                java.time.Instant.now(), "Class A", "219000000", 91.0, 12.0,
                null, null, null, null, null, null, null, null, null, null,
                null, null, null, null, null, null, null);

        assertThat(AisPositionValidation.validate(event)).isPresent();
    }

    @Test
    void parsesRealDmaArchiveTimestampAndPlaceholders() {
        String line = "10/12/2026 00:00:00,Class A,266331000,56.064997,11.087395,Under way using engine,0.0,15.9,203.9,207,Unknown,Unknown,,Undefined,,,,Undefined,,Unknown,,AIS,,,,";

        AisCsvParser.ParsedRow row = parser.parse(line);

        assertThat(row.isValid()).isTrue();
        assertThat(row.event().timestamp().toString()).isEqualTo("2026-12-10T00:00:00Z");
        assertThat(row.event().heading()).isEqualTo(207);
        assertThat(row.event().sog()).isEqualTo(15.9);
        assertThat(row.event().draught()).isNull();
        assertThat(row.event().eta()).isNull();
    }
}
