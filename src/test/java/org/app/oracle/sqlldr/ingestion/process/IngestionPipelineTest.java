package org.app.oracle.sqlldr.ingestion.process;

import org.app.oracle.sqlldr.ingestion.data.IngestUpstreamRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class IngestionPipelineTest {

    private static final Path SAMPLE = Path.of("data/upstream/feeds/20261218_CASH.csv");
    private final SqlLoader loader = mock(SqlLoader.class);

    @Test
    void stopsAtFirstTrailer(@TempDir Path directory) throws Exception {
        String batch = Files.readString(SAMPLE);
        Path feed = Files.writeString(directory.resolve(SAMPLE.getFileName()), batch + batch);

        new IngestionPipeline(new IngestUpstreamRequest(feed), loader).execute();

        verify(loader).load(feed, 6);
    }

    @Test
    void rejectsIncompleteBatchBeforeStartingLoader(@TempDir Path directory) throws IOException {
        String batch = Files.readString(SAMPLE);
        Path feed = Files.writeString(directory.resolve(SAMPLE.getFileName()),
                batch.substring(0, batch.lastIndexOf("END")));
        var pipeline = new IngestionPipeline(new IngestUpstreamRequest(feed), loader);

        assertThrows(IllegalArgumentException.class, pipeline::execute);
        verifyNoInteractions(loader);
    }
}
