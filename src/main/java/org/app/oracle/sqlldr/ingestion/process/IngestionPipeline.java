package org.app.oracle.sqlldr.ingestion.process;

import lombok.AllArgsConstructor;
import org.app.oracle.sqlldr.ingestion.data.IngestUpstreamRequest;


@AllArgsConstructor
public class IngestionPipeline {

    private final IngestUpstreamRequest request;

    public void execute() {

    }

}
