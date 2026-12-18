package org.app.oracle.sqlldr.ingestion.service;

import org.app.oracle.sqlldr.ingestion.process.IngestionPipeline;
import org.springframework.stereotype.Component;

@Component
public class IngestionDataFlowHandler {

    public void handlePipelineProcess(IngestionPipeline ingestionPipeline) {
        ingestionPipeline.execute();
    }
}
