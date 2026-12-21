package org.app.oracle.sqlldr.ingestion.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class UpstreamFeedService {

    private final IngestionDataFlowHandler handler;
    private final Path controls;
    private final ExecutorService worker = Executors.newSingleThreadExecutor(
            Thread.ofPlatform()
                    .name("oracle-sqllder-pool-processor")
                    .daemon(true)
                    .factory());

    public UpstreamFeedService(IngestionDataFlowHandler handler,
                               @Value("${ingestion.control-directory}") Path controls) {
        this.handler = handler;
        this.controls = controls;
    }

    public void ingest(Path sourceFile) {
        String name = sourceFile.getFileName().toString();
        int start = name.lastIndexOf('_') + 1;
        String type = name.substring(start, name.lastIndexOf('.')).toUpperCase(Locale.ROOT);
        if (type.equals("HOLDINGS")) {
            String assets = name.substring(0, start) + "ASSETS.csv";
            if (Files.exists(sourceFile.resolveSibling(assets))
                    || Files.exists(sourceFile.resolveSibling(".failed").resolve(assets))) {
                throw new IllegalStateException("Assets have not loaded for " + sourceFile);
            }
        }
        Path controlFile = controls.resolve(type + ".ctl");
        CompletableFuture.supplyAsync(() -> handler.ingest(sourceFile, controlFile), worker)
                .join();
    }

    @Order(Ordered.HIGHEST_PRECEDENCE)
    @EventListener(ContextClosedEvent.class)
    public void stop() {
        worker.shutdownNow();
        worker.close();
    }
}
