package org.app.oracle.sqlldr.ingestion.service;

import org.app.oracle.sqlldr.ingestion.data.IngestUpstreamRequest;
import org.app.oracle.sqlldr.ingestion.process.IngestionPipeline;
import org.app.oracle.sqlldr.ingestion.process.SqlLoader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.nio.file.Path;

@Service
public class UpstreamFeedService {

    private final IngestionDataFlowHandler ingestionHandler;
    private final SqlLoader sqlLoader;

    public UpstreamFeedService(IngestionDataFlowHandler ingestionHandler,
                               @Value("${ingestion.sqlldr}") String executable,
                               @Value("${spring.datasource.url}") String url,
                               @Value("${spring.datasource.username}") String username,
                               @Value("${spring.datasource.password}") String password) {
        this.ingestionHandler = ingestionHandler;
        this.sqlLoader = new SqlLoader(executable, url, username, password);
    }

    public void ingest(String sourceFile) {
        var request = new IngestUpstreamRequest(Path.of(sourceFile));
        ingestionHandler.handlePipelineProcess(new IngestionPipeline(request, sqlLoader));
    }
}
