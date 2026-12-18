package org.app.oracle.sqlldr.ingestion.process;

import org.app.oracle.sqlldr.ingestion.data.IngestUpstreamRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;

public record IngestionPipeline(IngestUpstreamRequest request, SqlLoader loader) {

    private static final String HEADER =
            "START,AS_OF_DATE,ACCOUNT_ID,FULL_NAME,BANK_NAME,BRANCH_CODE,ACCOUNT_TYPE,CURRENCY_CODE,BALANCE_AMOUNT";

    public void execute() {
        try {
            long rows = countDetailRows();
            loader.load(request.sourceFile(), rows);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot ingest " + request.sourceFile(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during CASH load", e);
        }
    }

    // WHEN filters records individually. LOAD limits the run to the first complete batch.
    private long countDetailRows() throws IOException {
        String prefix = "D," + request.asOfDate() + ",";
        try (var reader = Files.newBufferedReader(request.sourceFile())) {
            if (!HEADER.equals(reader.readLine())) {
                throw new IllegalArgumentException("Invalid CASH header");
            }
            long rows = 0;
            for (String line; (line = reader.readLine()) != null; ) {
                if (line.equals("END")) {
                    if (rows == 0) {
                        throw new IllegalArgumentException("Empty CASH batch");
                    }
                    return rows;
                }
                if (!line.startsWith(prefix)) {
                    throw new IllegalArgumentException("Expected " + prefix + " at line " + (rows + 2));
                }
                rows++;
            }
            throw new IllegalArgumentException("Missing END trailer");
        }
    }
}
