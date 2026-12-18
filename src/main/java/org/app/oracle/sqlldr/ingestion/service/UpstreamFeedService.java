package org.app.oracle.sqlldr.ingestion.service;

import lombok.AllArgsConstructor;
import org.app.oracle.sqlldr.ingestion.data.IngestUpstreamRequest;
import org.app.oracle.sqlldr.ingestion.process.IngestionPipeline;
import org.springframework.stereotype.Service;

@Service
@AllArgsConstructor
public class UpstreamFeedService {

    final IngestionDataFlowHandler ingestionHandler;


    public void ingest(String sourceFile) {
        var upstreamRequest = new IngestUpstreamRequest(sourceFile);

        var ingestPipeline = new IngestionPipeline(upstreamRequest);

        ingestionHandler.handlePipelineProcess(ingestPipeline);

    }

}
