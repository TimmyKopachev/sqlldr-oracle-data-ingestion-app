package org.app.oracle.sqlldr.ingestion.data;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IngestUpstreamRequestTest {

    @Test
    void parsesOnceAndReusesMetadata() {
        var path = Path.of("some directory", "20240229_CASH.csv");
        var request = new IngestUpstreamRequest(path);

        assertEquals(path, request.sourceFile());
        assertEquals("20240229_CASH.csv", request.fileName());
        assertEquals("CASH", request.type());
        assertEquals(LocalDate.of(2024, 2, 29), request.asOfDate());
        assertSame(request.asOfDate(), request.asOfDate());
    }

    @Test
    void rejectsInvalidDatesAndNamesAtConstruction() {
        assertThrows(IllegalArgumentException.class, () -> new IngestUpstreamRequest(Path.of("20260229_CASH.csv")));
        assertThrows(IllegalArgumentException.class, () -> new IngestUpstreamRequest(Path.of("20261218_OTHER.csv")));
    }
}
