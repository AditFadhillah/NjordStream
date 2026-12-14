package dk.njordstream.ais.ingestion;

import dk.njordstream.ais.common.VesselPositionEvent;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;

public class AisCsvParser {
    private static final DateTimeFormatter DMA_ISO_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final DateTimeFormatter DMA_ARCHIVE_FORMAT =
            DateTimeFormatter.ofPattern("dd/MM/yyyy HH:mm:ss");

    public ParsedRow parse(String line) {
        if (line == null || line.isBlank() || line.startsWith("# Timestamp")) {
            return ParsedRow.empty();
        }

        try {
            List<String> fields = splitCsv(line);
            if (fields.size() < 22) {
                return ParsedRow.invalid("Expected at least 22 columns, found " + fields.size());
            }

            VesselPositionEvent event = new VesselPositionEvent(
                    parseTimestamp(fields.get(0)),
                    fields.get(1),
                    fields.get(2).trim(),
                    parseDouble(fields.get(3), "latitude"),
                    parseDouble(fields.get(4), "longitude"),
                    fields.get(5),
                    parseNullableDouble(fields.get(6)),
                    parseNullableDouble(fields.get(7)),
                    parseNullableDouble(fields.get(8)),
                    parseNullableInteger(fields.get(9)),
                    fields.get(10),
                    fields.get(11),
                    fields.get(12),
                    fields.get(13),
                    fields.get(14),
                    parseNullableDouble(fields.get(15)),
                    parseNullableDouble(fields.get(16)),
                    fields.get(17),
                    parseNullableDouble(fields.get(18)),
                    fields.get(19),
                    parseNullableTimestamp(fields.get(20)),
                    fields.get(21)
            );
            return ParsedRow.valid(event);
        } catch (IllegalArgumentException | DateTimeParseException e) {
            return ParsedRow.invalid(e.getMessage());
        }
    }

    private static Instant parseTimestamp(String value) {
        String trimmed = value.trim();
        try {
            return LocalDateTime.parse(trimmed, DMA_ARCHIVE_FORMAT).toInstant(ZoneOffset.UTC);
        } catch (DateTimeParseException archiveFormatFailure) {
            return LocalDateTime.parse(trimmed, DMA_ISO_FORMAT).toInstant(ZoneOffset.UTC);
        }
    }

    private static Instant parseNullableTimestamp(String value) {
        String trimmed = value.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (isPlaceholder(trimmed)) {
            return null;
        }
        return parseTimestamp(trimmed);
    }

    private static double parseDouble(String value, String field) {
        try {
            return Double.parseDouble(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid " + field);
        }
    }

    private static Double parseNullableDouble(String value) {
        if (value == null || value.trim().isEmpty() || isPlaceholder(value)) {
            return null;
        }
        try {
            return Double.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Integer parseNullableInteger(String value) {
        if (value == null || value.trim().isEmpty() || isPlaceholder(value)) {
            return null;
        }
        try {
            return Integer.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static boolean isPlaceholder(String value) {
        if (value == null) {
            return true;
        }
        String normalized = value.trim();
        return normalized.isEmpty()
                || normalized.equalsIgnoreCase("Unknown")
                || normalized.equalsIgnoreCase("Undefined")
                || normalized.equalsIgnoreCase("N/A");
    }

    private static List<String> splitCsv(String line) {
        java.util.ArrayList<String> fields = new java.util.ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < line.length(); i++) {
            char ch = line.charAt(i);
            if (ch == '"') {
                quoted = !quoted;
            } else if (ch == ',' && !quoted) {
                fields.add(current.toString());
                current.setLength(0);
            } else {
                current.append(ch);
            }
        }
        fields.add(current.toString());
        return fields;
    }

    public record ParsedRow(VesselPositionEvent event, String error) {
        static ParsedRow valid(VesselPositionEvent event) {
            return new ParsedRow(event, null);
        }

        static ParsedRow invalid(String error) {
            return new ParsedRow(null, error);
        }

        static ParsedRow empty() {
            return new ParsedRow(null, null);
        }

        public boolean isValid() {
            return event != null;
        }

        public boolean isEmpty() {
            return event == null && error == null;
        }
    }
}
