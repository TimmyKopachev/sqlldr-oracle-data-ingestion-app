package org.app.oracle.sqlldr.ingestion.data;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;

public record IngestUpstreamRequest(Path sourceFile) {

    public IngestUpstreamRequest {
        if (!sourceFile.getFileName().toString().matches("[0-9]{8}_CASH[.]csv")) {
            throw new IllegalArgumentException("Expected yyyyMMdd_CASH.csv");
        }
    }

    public LocalDate asOfDate() {
        return LocalDate.parse(sourceFile.getFileName().toString().substring(0, 8),
                DateTimeFormatter.BASIC_ISO_DATE);
    }
}
