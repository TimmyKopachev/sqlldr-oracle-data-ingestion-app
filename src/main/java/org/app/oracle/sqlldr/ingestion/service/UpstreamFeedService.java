package org.app.oracle.sqlldr.ingestion.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.regex.Pattern;

@Service
public class UpstreamFeedService {

    // Camel's file include filter is case-insensitive by default.
    public static final Pattern FEED_NAME = Pattern.compile("(?-i)([0-9]{8})_(assets|holdings)[.]csv");

    private static final Logger log = LoggerFactory.getLogger(UpstreamFeedService.class);
    private final ExecutorService worker = Executors.newSingleThreadExecutor(
            Thread.ofPlatform().name("oracle-sqlldr-pool-processor").daemon(true).factory());
    private final IngestionDataFlowHandler handler;
    private final Duration timeout;
    private final Map<String, Consumer<Path>> loaders;

    public UpstreamFeedService(IngestionDataFlowHandler handler,
                               @Value("${ingestion.oracle-ctl-directory}") Path controls,
                               @Value("${ingestion.timeout}") Duration timeout) {
        this.handler = handler;
        this.timeout = timeout;
        this.loaders = Map.of(
                "assets", file -> load(file, controls.resolve("ASSETS.ctl")),
                "holdings", file -> {
                    requireAssetsReady(file);
                    load(file, controls.resolve("HOLDINGS.ctl"));
                });
    }

    public void ingest(Path sourceFile) {
        // FutureTask can interrupt waitFor(). The outer future completes only after process cleanup.
        var load = new FutureTask<Void>(() -> dispatch(sourceFile), null);
        var finished = CompletableFuture.runAsync(load, worker);
        try {
            finished.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            load.get(); // Propagate the loader's exception, if any.
        } catch (TimeoutException | InterruptedException e) {
            load.cancel(true);
            // Allow graceful termination and the forced stop without hanging the Camel poll.
            finished.completeOnTimeout(null, 2, TimeUnit.SECONDS).join();
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.error("Feed ingestion stopped for {} (timeout {})", sourceFile, timeout, e);
            throw new CompletionException(e);
        } catch (ExecutionException e) {
            log.error("Feed ingestion failed for {}", sourceFile, e.getCause());
            throw new CompletionException(e.getCause());
        }
    }

    private void dispatch(Path sourceFile) {
        var name = FEED_NAME.matcher(sourceFile.getFileName().toString());
        if (!name.matches()) {
            throw new IllegalArgumentException("Invalid feed filename: " + sourceFile);
        }
        LocalDate.parse(name.group(1), DateTimeFormatter.BASIC_ISO_DATE);
        loaders.get(name.group(2)).accept(sourceFile);
    }

    private void load(Path sourceFile, Path controlFile) {
        var result = handler.ingest(sourceFile, controlFile);
        if (result.getLeft() != 0) {
            throw new IllegalStateException("sqlldr exited with " + result.getLeft() + " for " + result.getRight());
        }
    }

    private void requireAssetsReady(Path holdings) {
        String assets = holdings.getFileName().toString().replace("_holdings.csv", "_assets.csv");
        if (Files.exists(holdings.resolveSibling(assets))
                || Files.exists(holdings.resolveSibling(".failed").resolve(assets))) {
            throw new IllegalStateException("Assets have not loaded for " + holdings);
        }
    }

    @Order(Ordered.HIGHEST_PRECEDENCE)
    @EventListener(ContextClosedEvent.class)
    public void stop() {
        worker.shutdownNow();
        worker.close();
    }
}
