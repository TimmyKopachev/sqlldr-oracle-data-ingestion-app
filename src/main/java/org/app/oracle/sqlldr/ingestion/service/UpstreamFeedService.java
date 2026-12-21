package org.app.oracle.sqlldr.ingestion.service;

import org.app.oracle.sqlldr.ingestion.data.SqlLoaderResult;
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;

@Service
public class UpstreamFeedService {

    private static final Path FEEDS = Path.of("data/upstream/feeds");
    private static final Path CONTROLS = Path.of("data/upstream/control");

    private final IngestionDataFlowHandler handler;

    public UpstreamFeedService(IngestionDataFlowHandler handler) {
        this.handler = handler;
    }

    public CompletableFuture<List<SqlLoaderResult>> ingest() {
        return CompletableFuture.supplyAsync(() -> {
            var assets = handler.ingest(FEEDS.resolve("20261218_ASSETS.csv"), CONTROLS.resolve("ASSETS.ctl"));
            if (assets.exitCode() != 0) {
                return List.of(assets);
            }
            var holdings = handler.ingest(FEEDS.resolve("20261218_HOLDINGS.csv"), CONTROLS.resolve("HOLDINGS.ctl"));
            return List.of(assets, holdings);
        }, Thread::startVirtualThread);
    }
}
