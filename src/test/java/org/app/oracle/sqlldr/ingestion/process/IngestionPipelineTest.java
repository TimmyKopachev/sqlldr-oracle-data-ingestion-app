package org.app.oracle.sqlldr.ingestion.process;

import org.app.oracle.sqlldr.ingestion.data.IngestUpstreamRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IngestionPipelineTest {

    private static final Path SAMPLE = Path.of("data/upstream/feeds/20261218_CASH.csv");

    @Test
    void stopsAtFirstTrailer(@TempDir Path directory) throws Exception {
        String batch = Files.readString(SAMPLE);
        Path feed = Files.writeString(directory.resolve(SAMPLE.getFileName()), batch + batch);

        var pipeline = new IngestionPipeline(new IngestUpstreamRequest(feed));
        assertEquals(6, pipeline.countDetailRows());
    }

    @Test
    void rejectsIncompleteBatchBeforeStartingLoader(@TempDir Path directory) throws IOException {
        String batch = Files.readString(SAMPLE);
        Path feed = Files.writeString(directory.resolve(SAMPLE.getFileName()),
                batch.substring(0, batch.lastIndexOf("END")));
        var pipeline = new IngestionPipeline(new IngestUpstreamRequest(feed));

        assertThrows(IllegalArgumentException.class, pipeline::countDetailRows);
    }
}
