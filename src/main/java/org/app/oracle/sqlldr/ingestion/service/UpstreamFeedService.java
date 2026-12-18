package org.app.oracle.sqlldr.ingestion.service;

import org.app.oracle.sqlldr.ingestion.data.IngestUpstreamRequest;
import org.app.oracle.sqlldr.ingestion.data.SqlLoaderResult;
import org.app.oracle.sqlldr.ingestion.process.IngestionPipeline;
import org.springframework.stereotype.Service;

import java.nio.file.Path;

@Service
public class UpstreamFeedService {

    private final IngestionDataFlowHandler ingestionHandler;

    public UpstreamFeedService(IngestionDataFlowHandler ingestionHandler) {
        this.ingestionHandler = ingestionHandler;
    }

    public SqlLoaderResult ingest(String sourceFile) {
        var request = new IngestUpstreamRequest(Path.of(sourceFile));
        return ingestionHandler.handlePipelineProcess(new IngestionPipeline(request));
    }
}
